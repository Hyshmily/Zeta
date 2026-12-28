/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.transport.grpc.app;

import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.util.Internal;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Hashtable;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import javax.naming.Context;
import javax.naming.NameNotFoundException;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.Attributes;
import javax.naming.directory.DirContext;
import javax.naming.directory.InitialDirContext;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Worker discovery from DNS: parses {@code dns://<service>[?port=<portName>]}, expands unqualified
 * service names using {@code /etc/resolv.conf} {@code search} domains when present, queries SRV
 * records first, and falls back to A/AAAA lookup on {@link TransportProperties#DEFAULT_PORT} when
 * SRV records are absent.
 *
 * <p>Each Worker's node id arrives on the connection's greeting heartbeat, so discovery needs no API
 * server access or registry. A resolution failure returns an empty list rather than throwing so the
 * caller keeps live streams untouched during transient DNS outages.
 */
@Internal
@Slf4j
public final class DnsWorkerDiscovery implements WorkerDiscovery {

  /** Default SRV port name when {@code ?port=} is omitted from a {@code dns://} URI. */
  public static final String DEFAULT_PORT_NAME = "stream";

  /** Prefix identifying DNS discovery in {@code zeta.workers}. */
  static final String URI_SCHEME = "dns://";

  private static final int DEFAULT_NDOTS = 1;
  private static final int MAX_NDOTS = 15;
  private static final Path RESOLV_CONF = Path.of("/etc/resolv.conf");
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  private static final String[] SRV = { "SRV" };

  /** Bounded JNDI environment so a broken resolver cannot block refresh threads indefinitely. */
  private static final Map<String, String> JNDI_ENV = Map.of(
    Context.INITIAL_CONTEXT_FACTORY,
    "com.sun.jndi.dns.DnsContextFactory",
    Context.PROVIDER_URL,
    "dns:",
    "com.sun.jndi.dns.timeout.initial",
    "2000",
    "com.sun.jndi.dns.timeout.retries",
    "2"
  );

  private final AtomicBoolean failureLogged = new AtomicBoolean();
  private final AddressLookup addressLookup;
  private final List<String> candidates;
  private final int fallbackPort;
  private final String portName;
  private final String service;
  private final Lookup lookup;

  /**
   * Parses {@code dns://<service>[?port=<portName>]} using JNDI SRV lookup, system A/AAAA fallback
   * on {@link TransportProperties#DEFAULT_PORT}, and {@code /etc/resolv.conf} search-domain expansion.
   *
   * @param uri the discovery URI
   * @return the configured discovery
   * @throws IllegalArgumentException when the URI is malformed or carries unsupported parameters
   */
  public static DnsWorkerDiscovery fromUri(String uri) {
    return fromUri(uri, TransportProperties.DEFAULT_PORT);
  }

  /**
   * Parses {@code dns://<service>[?port=<portName>]} using JNDI SRV lookup, system A/AAAA fallback
   * on {@code fallbackPort}, and {@code /etc/resolv.conf} search-domain expansion.
   *
   * @param uri          the discovery URI
   * @param fallbackPort port used when falling back to A/AAAA lookup in {@code [1, 65535]}
   * @return the configured discovery
   * @throws IllegalArgumentException when the URI or port is malformed
   */
  public static DnsWorkerDiscovery fromUri(String uri, int fallbackPort) {
    String trimmed = uri == null ? "" : uri.trim();
    URI parsed;
    try {
      parsed = URI.create(trimmed);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid dns:// Worker URI: " + uri, e);
    }
    if (!"dns".equalsIgnoreCase(parsed.getScheme()) || !trimmed.regionMatches(true, 0, URI_SCHEME, 0, 6)) {
      throw new IllegalArgumentException("Worker DNS URI must start with dns://, got: " + uri);
    }
    if (parsed.getUserInfo() != null) {
      throw new IllegalArgumentException("Worker DNS URI must not contain user info, got: " + uri);
    }
    if (parsed.getFragment() != null) {
      throw new IllegalArgumentException("Worker DNS URI must not contain a fragment, got: " + uri);
    }
    String host = parsed.getHost();
    if (host == null || host.isBlank()) {
      throw new IllegalArgumentException("Worker DNS URI must specify a service name, got: " + uri);
    }
    if (parsed.getPort() != -1) {
      throw new IllegalArgumentException("Worker DNS URI must not specify a numeric port, got: " + uri);
    }
    String path = parsed.getRawPath();
    if (path != null && !path.isEmpty() && !"/".equals(path)) {
      throw new IllegalArgumentException("Worker DNS URI must not contain a path, got: " + uri);
    }
    String portName = parsePortQuery(parsed.getRawQuery(), uri);
    return new DnsWorkerDiscovery(host, portName, fallbackPort);
  }

  /**
   * Creates the default discovery using JNDI SRV lookup, A/AAAA fallback on
   * {@link TransportProperties#DEFAULT_PORT}, and {@code /etc/resolv.conf} search domains.
   *
   * @param service  the Service name, e.g. {@code zeta-worker} or {@code zeta-worker.order.svc.cluster.local}
   * @param portName the Service port name whose SRV records to read, e.g. {@code stream}
   */
  public DnsWorkerDiscovery(String service, String portName) {
    this(service, portName, TransportProperties.DEFAULT_PORT);
  }

  /**
   * Creates the default discovery using JNDI SRV lookup, A/AAAA fallback on {@code fallbackPort},
   * and {@code /etc/resolv.conf} search domains and {@code ndots}.
   */
  public DnsWorkerDiscovery(String service, String portName, int fallbackPort) {
    this(
      service,
      portName,
      DnsWorkerDiscovery::jndiLookup,
      DnsWorkerDiscovery::inetAddressLookup,
      readResolvConfig(RESOLV_CONF),
      fallbackPort
    );
  }

  /**
   * Creates a discovery over an injected SRV lookup using {@value #DEFAULT_PORT_NAME} (no A/AAAA
   * fallback or search expansion).
   *
   * @param service the Service name
   * @param lookup  returns the raw SRV records of a query name
   */
  DnsWorkerDiscovery(String service, Lookup lookup) {
    this(service, DEFAULT_PORT_NAME, lookup, name -> List.of(), ResolvConfig.EMPTY, TransportProperties.DEFAULT_PORT);
  }

  /**
   * Creates a discovery over injected SRV lookup, A/AAAA fallback, and search domains (with default
   * {@code ndots = 1} and {@link TransportProperties#DEFAULT_PORT}).
   */
  DnsWorkerDiscovery(
    String service,
    String portName,
    Lookup lookup,
    AddressLookup addressLookup,
    List<String> searchDomains
  ) {
    this(
      service,
      portName,
      lookup,
      addressLookup,
      new ResolvConfig(searchDomains, DEFAULT_NDOTS),
      TransportProperties.DEFAULT_PORT
    );
  }

  /**
   * Creates a discovery over injected SRV lookup, A/AAAA fallback, {@code resolv.conf} settings,
   * and fallback port.
   */
  DnsWorkerDiscovery(
    String service,
    String portName,
    Lookup lookup,
    AddressLookup addressLookup,
    ResolvConfig resolvConfig,
    int fallbackPort
  ) {
    if (service == null || service.isBlank()) {
      throw new IllegalArgumentException("service must not be blank");
    }
    if (portName == null || portName.isBlank()) {
      throw new IllegalArgumentException("portName must not be blank");
    }
    if (fallbackPort < 1 || fallbackPort > 65_535) {
      throw new IllegalArgumentException("fallbackPort must be in [1, 65535], got: " + fallbackPort);
    }
    String trimmedService = service.trim();
    boolean rooted = trimmedService.endsWith(".");
    this.service = stripTrailingDot(trimmedService);
    this.portName = portName.trim();
    this.fallbackPort = fallbackPort;
    this.lookup = lookup;
    this.addressLookup = addressLookup;
    this.candidates = buildCandidates(this.service, rooted, resolvConfig.searchDomains(), resolvConfig.ndots());
  }

  @Override
  public List<WorkerEndpoint> resolve() {
    Set<WorkerEndpoint> unique = new TreeSet<>(
      Comparator.comparing(WorkerEndpoint::host).thenComparingInt(WorkerEndpoint::port)
    );
    try {
      for (String candidate : candidates) {
        List<String> records = lookup.lookup("_" + portName + "._tcp." + candidate);
        for (String record : records) {
          WorkerEndpoint endpoint = parseSrv(record);
          if (endpoint != null) {
            unique.add(endpoint);
          }
        }

        if (!unique.isEmpty()) {
          failureLogged.set(false);
          return List.copyOf(unique);
        }
      }

      for (String candidate : candidates) {
        List<String> addresses = addressLookup.lookup(candidate);
        for (String address : addresses) {
          if (address != null && !address.isBlank()) {
            unique.add(new WorkerEndpoint(address.trim(), fallbackPort));
          }
        }

        if (!unique.isEmpty()) {
          failureLogged.set(false);
          return List.copyOf(unique);
        }
      }
    } catch (RuntimeException e) {
      // One WARN per outage: cold-start retry runs every second, so repeated failures log at DEBUG.
      if (failureLogged.compareAndSet(false, true)) {
        log.warn("Worker DNS lookup for {} failed; keeping the live streams", service, e);
      } else {
        log.debug("Worker DNS lookup for {} still failing", service, e);
      }
      return List.of();
    }
    failureLogged.set(false);
    log.debug("No SRV or A/AAAA records for {} yet", service);
    return List.of();
  }

  /** Parsed {@code search}/{@code domain} suffixes and {@code options ndots} from {@code resolv.conf}. */
  record ResolvConfig(List<String> searchDomains, int ndots) {
    static final ResolvConfig EMPTY = new ResolvConfig(List.of(), DEFAULT_NDOTS);
  }

  /**
   * Reads {@code search} and {@code domain} entries from a {@code resolv.conf} file, returning an
   * empty list when the file is absent or unreadable.
   */
  static List<String> readSearchDomains(Path resolvConf) {
    return readResolvConfig(resolvConf).searchDomains();
  }

  /**
   * Reads {@code search}, {@code domain}, and {@code options ndots:N} from a {@code resolv.conf}
   * file, returning defaults when absent or unreadable.
   */
  static ResolvConfig readResolvConfig(Path resolvConf) {
    if (!Files.isRegularFile(resolvConf)) {
      return ResolvConfig.EMPTY;
    }

    int ndots = DEFAULT_NDOTS;
    Set<String> domains = new LinkedHashSet<>();
    try {
      for (String rawLine : Files.readAllLines(resolvConf, StandardCharsets.UTF_8)) {
        String line = stripComment(rawLine).trim();
        if (line.isEmpty()) {
          continue;
        }

        String[] parts = WHITESPACE.split(line);
        if (parts.length < 2) {
          continue;
        }

        if ("search".equals(parts[0]) || "domain".equals(parts[0])) {
          for (int i = 1; i < parts.length; i++) {
            String domain = stripTrailingDot(parts[i].trim());
            if (!domain.isEmpty()) {
              domains.add(domain);
            }
          }
        } else if ("options".equals(parts[0])) {
          for (int i = 1; i < parts.length; i++) {
            if (parts[i].startsWith("ndots:")) {
              ndots = parseNdots(parts[i].substring(6), ndots);
            }
          }
        }
      }
    } catch (IOException | SecurityException e) {
      log.debug("Unable to read DNS resolver config from {}", resolvConf, e);
      return ResolvConfig.EMPTY;
    }
    return new ResolvConfig(List.copyOf(domains), ndots);
  }

  private static int parseNdots(String raw, int fallback) {
    try {
      int parsed = Integer.parseInt(raw.trim());
      return parsed >= 0 ? Math.min(parsed, MAX_NDOTS) : fallback;
    } catch (NumberFormatException e) {
      return fallback;
    }
  }

  private static List<String> buildCandidates(String service, boolean rooted, List<String> searchDomains, int ndots) {
    if (rooted || searchDomains.isEmpty()) {
      return List.of(service);
    }

    int dotCount = countDots(service);
    Set<String> ordered = new LinkedHashSet<>(searchDomains.size() + 1);
    if (dotCount >= ndots) {
      ordered.add(service);
    }
    for (String domain : searchDomains) {
      String cleaned = stripTrailingDot(domain.trim());
      if (!cleaned.isEmpty()) {
        ordered.add(service + "." + cleaned);
      }
    }
    ordered.add(service);
    return List.copyOf(ordered);
  }

  private static int countDots(String value) {
    int count = 0;
    for (int i = 0; i < value.length(); i++) {
      if (value.charAt(i) == '.') {
        count++;
      }
    }
    return count;
  }

  private static String parsePortQuery(@Nullable String rawQuery, String uri) {
    if (rawQuery == null || rawQuery.isEmpty()) {
      return DEFAULT_PORT_NAME;
    }

    String portName = null;
    for (String param : rawQuery.split("&")) {
      if (param.isEmpty()) {
        continue;
      }

      int eq = param.indexOf('=');
      if (eq <= 0 || eq == param.length() - 1) {
        throw new IllegalArgumentException("Invalid query parameter in Worker DNS URI: " + uri);
      }

      String key = param.substring(0, eq);
      String value = param.substring(eq + 1);
      if (!"port".equals(key) || value.isBlank()) {
        throw new IllegalArgumentException("Worker DNS URI only supports non-blank ?port=<portName>, got: " + uri);
      }

      if (portName != null) {
        throw new IllegalArgumentException("Duplicate port parameter in Worker DNS URI: " + uri);
      }
      portName = value.trim();
    }
    return portName == null ? DEFAULT_PORT_NAME : portName;
  }

  private static @Nullable WorkerEndpoint parseSrv(String record) {
    String[] parts = WHITESPACE.split(record.trim());
    if (parts.length != 4) {
      log.debug("Skipping malformed SRV record: {}", record);
      return null;
    }

    String target = stripTrailingDot(parts[3]);
    if (target.isBlank()) {
      log.debug("Skipping SRV record with a blank target: {}", record);
      return null;
    }

    try {
      return new WorkerEndpoint(target, Integer.parseInt(parts[2]));
    } catch (RuntimeException e) {
      log.debug("Skipping unusable SRV record: {}", record, e);
      return null;
    }
  }

  private static String stripComment(String line) {
    int hash = line.indexOf('#');
    int semi = line.indexOf(';');
    int cut = hash < 0 ? semi : (semi < 0 ? hash : Math.min(hash, semi));
    return cut < 0 ? line : line.substring(0, cut);
  }

  private static String stripTrailingDot(String value) {
    return value.endsWith(".") ? value.substring(0, value.length() - 1) : value;
  }

  /** Raw SRV rdata lookup for one query name. */
  @FunctionalInterface
  interface Lookup {
    List<String> lookup(String name);
  }

  /** A/AAAA fallback lookup for one service name. */
  @FunctionalInterface
  interface AddressLookup {
    List<String> lookup(String name);
  }

  private static List<String> jndiLookup(String name) {
    DirContext context = null;
    try {
      context = new InitialDirContext(new Hashtable<>(JNDI_ENV));
      Attributes attributes = context.getAttributes(name, SRV);
      Attribute srv = attributes.get(SRV[0]);
      if (srv == null) {
        return List.of();
      }

      List<String> records = new ArrayList<>(srv.size());
      for (int i = 0; i < srv.size(); i++) {
        Object value = srv.get(i);
        if (value != null) {
          records.add(value.toString());
        }
      }
      return records;
    } catch (NameNotFoundException e) {
      return List.of();
    } catch (NamingException e) {
      throw new IllegalStateException("SRV lookup failed for " + name, e);
    } finally {
      if (context != null) {
        try {
          context.close();
        } catch (NamingException e) {
          // A lookup already produced its answer; a failed close leaks nothing but a socket.
        }
      }
    }
  }

  private static List<String> inetAddressLookup(String name) {
    try {
      InetAddress[] addresses = InetAddress.getAllByName(name);
      List<String> hosts = new ArrayList<>(addresses.length);
      for (InetAddress address : addresses) {
        hosts.add(address.getHostAddress());
      }
      return hosts;
    } catch (UnknownHostException e) {
      return List.of();
    }
  }
}
