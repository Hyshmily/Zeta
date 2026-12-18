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

import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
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
 * Worker discovery through a Kubernetes headless Service: each ready pod has an SRV record whose
 * target is its stable DNS name, and the first label of that name is the node id.
 *
 * <p>The record shape is why this works without a registry. A StatefulSet's pod
 * {@code zeta-worker-0} behind the headless Service {@code zeta-worker} publishes
 * {@code _stream._tcp.zeta-worker.&lt;ns&gt;.svc.cluster.local. SRV 0 100 9090
 * zeta-worker-0.zeta-worker.&lt;ns&gt;.svc.cluster.local.} — the target answers "which pod", the
 * port answers "which port", and the convention that a Worker's {@code zeta.worker.node-id} equals
 * its pod name answers "which node id". Discovery therefore needs no API server access and no
 * extra dependency, only the cluster's DNS.
 *
 * <p>A resolution failure returns an empty list rather than throwing: the caller keeps the live
 * streams, so a DNS blip cannot close half the topology. The same applies to an empty answer, which
 * is what a cold start or a scaled-to-zero Service looks like.
 */
@Internal
@Slf4j
public final class DnsWorkerDiscovery implements WorkerDiscovery {

  /** SRV rdata is whitespace-separated; the pattern is compiled once, not per record. */
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");

  /** The bounded JNDI environment: a broken resolver must not hold a refresh thread for its default. */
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

  private static final String[] SRV = { "SRV" };

  private final AtomicBoolean failureLogged = new AtomicBoolean();

  private final String portName;
  private final String service;
  private final Lookup lookup;

  /**
   * Creates the default discovery, which queries DNS through JNDI.
   *
   * @param service  the headless Service, e.g. {@code zeta-worker.order.svc.cluster.local}
   * @param portName the Service port name whose SRV records to read, e.g. {@code stream}
   */
  public DnsWorkerDiscovery(String service, String portName) {
    this(service, portName, DnsWorkerDiscovery::jndiLookup);
  }

  /**
   * Creates a discovery over an injected lookup, which is how the parsing is tested without a
   * cluster.
   *
   * @param service  the headless Service name
   * @param portName the Service port name
   * @param lookup   returns the raw SRV records of a query name
   */
  DnsWorkerDiscovery(String service, String portName, Lookup lookup) {
    if (service == null || service.isBlank()) {
      throw new IllegalArgumentException("service must not be blank");
    }
    if (portName == null || portName.isBlank()) {
      throw new IllegalArgumentException("portName must not be blank");
    }
    this.service = stripTrailingDot(service.trim());
    this.portName = portName.trim();
    this.lookup = lookup;
  }

  @Override
  public List<WorkerEndpoint> resolve() {
    List<String> records;
    try {
      records = lookup.lookup("_" + portName + "._tcp." + service);
    } catch (RuntimeException e) {
      // One WARN per outage: the cold-start retry runs every second, and a resolver that stays down
      // would otherwise write the same stack trace on every attempt.
      if (failureLogged.compareAndSet(false, true)) {
        log.warn("Worker SRV lookup for {} failed; keeping the live streams", service, e);
      } else {
        log.debug("Worker SRV lookup for {} still failing", service, e);
      }
      return List.of();
    }
    failureLogged.set(false);
    if (records.isEmpty()) {
      log.debug("No SRV records for {} yet", service);
      return List.of();
    }

    // One endpoint per node id: a repeated SRV target is the same pod announced twice, not two pods.
    Map<String, WorkerEndpoint> byNodeId = new HashMap<>(CollectionSizing.capacity(records.size()));
    for (String record : records) {
      WorkerEndpoint endpoint = parse(record);
      if (endpoint != null) {
        byNodeId.putIfAbsent(endpoint.nodeId(), endpoint);
      }
    }
    List<WorkerEndpoint> endpoints = new ArrayList<>(byNodeId.values());
    endpoints.sort(Comparator.comparing(WorkerEndpoint::nodeId));
    return endpoints;
  }

  /**
   * Parses one SRV record, {@code priority weight port target}.
   *
   * @param record the raw rdata
   * @return the endpoint, or {@code null} when the record is malformed (skipped, not fatal)
   */
  private static @Nullable WorkerEndpoint parse(String record) {
    String[] parts = WHITESPACE.split(record.trim());
    if (parts.length != 4) {
      log.debug("Skipping malformed SRV record: {}", record);
      return null;
    }

    String target = stripTrailingDot(parts[3]);
    int nodeSeparator = target.indexOf('.');
    if (nodeSeparator <= 0) {
      // A bare host has no first label to use as the node id.
      log.debug("Skipping SRV target without a node label: {}", target);
      return null;
    }
    try {
      return new WorkerEndpoint(target.substring(0, nodeSeparator), target, Integer.parseInt(parts[2]));
    } catch (RuntimeException e) {
      log.debug("Skipping unusable SRV record: {}", record, e);
      return null;
    }
  }

  private static String stripTrailingDot(String value) {
    return value.endsWith(".") ? value.substring(0, value.length() - 1) : value;
  }

  /**
   * The raw SRV rdata of one query name.
   */
  @FunctionalInterface
  interface Lookup {
    /**
     * Queries the SRV records.
     *
     * @param name the query name, e.g. {@code _stream._tcp.zeta-worker.order.svc.cluster.local}
     * @return the raw records, never {@code null}; an empty list when the name has none
     * @throws RuntimeException when the lookup cannot be performed at all
     */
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
}
