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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.testkit.WorkerDiscoveryContract;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

/** Unit and contract tests for {@link DnsWorkerDiscovery} SRV parsing and outage degradation. */
@ZetaUnitTest
class DnsWorkerDiscoveryTest implements WorkerDiscoveryContract {

  @Override
  public WorkerDiscovery validDiscovery() {
    return new DnsWorkerDiscovery("zeta-worker.order.svc.cluster.local.", name ->
      List.of(
        "0 100 9090 zeta-worker-1.zeta-worker.order.svc.cluster.local.",
        "0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local."
      )
    );
  }

  @Override
  public Optional<WorkerDiscovery> failingDiscovery() {
    return Optional.of(
      new DnsWorkerDiscovery("zeta-worker", name -> {
        throw new IllegalStateException("nameserver unreachable");
      })
    );
  }

  @Test
  void recordsBecomeEndpointsSortedByHost() {
    ScriptedLookup lookup = new ScriptedLookup();
    lookup.answer = List.of(
      "0 100 9090 zeta-worker-1.zeta-worker.order.svc.cluster.local.",
      "0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local."
    );

    DnsWorkerDiscovery discovery = new DnsWorkerDiscovery("zeta-worker.order.svc.cluster.local.", lookup);
    List<WorkerEndpoint> endpoints = discovery.resolve();

    assertThat(discovery.isDynamic()).isTrue();
    assertThat(endpoints).hasSize(2);
    assertThat(endpoints.get(0).host()).isEqualTo("zeta-worker-0.zeta-worker.order.svc.cluster.local");
    assertThat(endpoints.get(1).host()).isEqualTo("zeta-worker-1.zeta-worker.order.svc.cluster.local");
    assertThat(lookup.queried).isEqualTo("_stream._tcp.zeta-worker.order.svc.cluster.local");
    assertThat(endpoints.get(0).port()).isEqualTo(9090);
  }

  @Test
  void repeatedTargetIsOnePodNotTwo() {
    ScriptedLookup lookup = new ScriptedLookup();
    lookup.answer = List.of(
      "0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local.",
      "0 50 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local."
    );

    assertThat(new DnsWorkerDiscovery("zeta-worker", lookup).resolve()).hasSize(1);
  }

  @Test
  void malformedRecordsAreSkippedWithoutFailingBatch() {
    ScriptedLookup lookup = new ScriptedLookup();
    lookup.answer = List.of(
      "not a srv record",
      "0 100 9090 .",
      "0 100 not-a-port zeta-worker-0.zeta-worker.order.svc.cluster.local.",
      "0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local."
    );

    List<WorkerEndpoint> endpoints = new DnsWorkerDiscovery("zeta-worker", lookup).resolve();

    assertThat(endpoints).hasSize(1);
    assertThat(endpoints.get(0).host()).isEqualTo("zeta-worker-0.zeta-worker.order.svc.cluster.local");
  }

  @Test
  void failingLookupLogsWarnOncePerOutageAndResetsOnRecovery() {
    boolean[] fail = { true };
    DnsWorkerDiscovery discovery = new DnsWorkerDiscovery("zeta-worker", name -> {
      if (fail[0]) {
        throw new IllegalStateException("nameserver unreachable");
      }
      return List.of("0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local.");
    });

    Logger logger = (Logger) LoggerFactory.getLogger(DnsWorkerDiscovery.class);
    ThreadWarnAppender appender = new ThreadWarnAppender(Thread.currentThread().getId());
    appender.start();
    logger.addAppender(appender);
    try {
      assertThat(discovery.resolve()).isEmpty();
      assertThat(discovery.resolve()).isEmpty();
      assertThat(appender.warnings).hasSize(1);

      fail[0] = false;
      assertThat(discovery.resolve()).hasSize(1);

      fail[0] = true;
      assertThat(discovery.resolve()).isEmpty();
      assertThat(appender.warnings).hasSize(2);
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void anEmptyAnswerAfterAFailureResetsTheOutageFlag() {
    int[] mode = { 0 };
    DnsWorkerDiscovery discovery = new DnsWorkerDiscovery(
      "zeta-worker",
      name ->
        switch (mode[0]) {
          case 0 -> throw new IllegalStateException("nameserver unreachable");
          case 1 -> List.of();
          default -> throw new IllegalStateException("nameserver unreachable again");
        }
    );

    Logger logger = (Logger) LoggerFactory.getLogger(DnsWorkerDiscovery.class);
    ThreadWarnAppender appender = new ThreadWarnAppender(Thread.currentThread().getId());
    appender.start();
    logger.addAppender(appender);
    try {
      assertThat(discovery.resolve()).isEmpty();
      assertThat(appender.warnings).hasSize(1);

      mode[0] = 1;
      assertThat(discovery.resolve()).isEmpty();
      assertThat(appender.warnings).as("an empty answer is not a failure").hasSize(1);

      mode[0] = 2;
      assertThat(discovery.resolve()).isEmpty();
      assertThat(appender.warnings).as("the empty answer ended the previous outage").hasSize(2);
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void emptyAnswerIsEmptyList() {
    assertThat(new DnsWorkerDiscovery("zeta-worker", name -> List.of()).resolve()).isEmpty();
  }

  @Test
  void blankServiceOrPortNameIsRejectedAtConstruction() {
    assertThatThrownBy(() -> new DnsWorkerDiscovery(" ", "stream"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("service");
    assertThatThrownBy(() -> new DnsWorkerDiscovery("zeta-worker", " "))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("portName");
  }

  @Test
  void parsesDnsUriAndRejectsInvalidForms() {
    assertThat(DnsWorkerDiscovery.fromUri("dns://zeta-worker")).isNotNull();
    assertThat(DnsWorkerDiscovery.fromUri("dns://zeta-worker.order.svc.cluster.local?port=grpc")).isNotNull();
    assertThat(DnsWorkerDiscovery.fromUri("dns://zeta-worker?port=grpc&")).isNotNull();

    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://[invalid")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("http://zeta-worker")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://zeta-worker:9090")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://zeta-worker/extra")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://zeta-worker?foo=bar")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://zeta-worker?port")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://zeta-worker?port=")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://zeta-worker?port=a&port=b")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://user@zeta-worker")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DnsWorkerDiscovery.fromUri("dns://zeta-worker#frag")).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void readsSearchDomainsFromResolvConfAndHandlesMissingFile(@TempDir Path dir) throws Exception {
    Path missing = dir.resolve("missing-resolv.conf");
    assertThat(DnsWorkerDiscovery.readSearchDomains(missing)).isEmpty();
    assertThat(DnsWorkerDiscovery.readSearchDomains(dir)).isEmpty();

    Path resolv = dir.resolve("resolv.conf");
    Files.writeString(
      resolv,
      "# comment\n; semicolon comment\n\nsearch\nsearch order.svc.cluster.local. svc.cluster.local\n" +
        "nameserver 10.0.0.10\ndomain cluster.local\noptions ndots:5 timeout:2\n",
      StandardCharsets.UTF_8
    );
    DnsWorkerDiscovery.ResolvConfig parsed = DnsWorkerDiscovery.readResolvConfig(resolv);
    assertThat(parsed.searchDomains()).containsExactly("order.svc.cluster.local", "svc.cluster.local", "cluster.local");
    assertThat(parsed.ndots()).isEqualTo(5);
    assertThat(DnsWorkerDiscovery.readSearchDomains(resolv)).containsExactly(
      "order.svc.cluster.local",
      "svc.cluster.local",
      "cluster.local"
    );
  }

  @Test
  void expandsUnqualifiedServiceUsingSearchDomainsAndFallsBackToAddressLookup() {
    List<String> srvQueries = new ArrayList<>();
    List<String> addrQueries = new ArrayList<>();
    DnsWorkerDiscovery srvExpanded = new DnsWorkerDiscovery(
      "zeta-worker",
      "stream",
      name -> {
        srvQueries.add(name);
        return name.endsWith(".order.svc.cluster.local")
          ? List.of("0 100 9091 pod-0.order.svc.cluster.local.")
          : List.of();
      },
      name -> {
        addrQueries.add(name);
        return List.of("10.0.0.9");
      },
      List.of("order.svc.cluster.local", "svc.cluster.local")
    );
    assertThat(srvExpanded.resolve()).containsExactly(new WorkerEndpoint("pod-0.order.svc.cluster.local", 9091));
    assertThat(srvQueries).containsExactly("_stream._tcp.zeta-worker.order.svc.cluster.local");
    assertThat(addrQueries).isEmpty();

    DnsWorkerDiscovery fallback = new DnsWorkerDiscovery(
      "zeta-worker",
      "stream",
      name -> List.of(),
      name ->
        name.equals("zeta-worker.order.svc.cluster.local")
          ? Arrays.asList("10.0.0.2", " ", null, "10.0.0.1")
          : List.of(),
      new DnsWorkerDiscovery.ResolvConfig(List.of("order.svc.cluster.local"), 1),
      19090
    );
    assertThat(fallback.resolve()).containsExactly(
      new WorkerEndpoint("10.0.0.1", 19090),
      new WorkerEndpoint("10.0.0.2", 19090)
    );

    // Cross-namespace service name (1 dot) expands under K8s ndots:5, while keeping bare service fallback.
    List<String> crossNsQueries = new ArrayList<>();
    DnsWorkerDiscovery crossNs = new DnsWorkerDiscovery(
      "zeta-worker.zeta",
      "stream",
      name -> {
        crossNsQueries.add(name);
        return name.equals("_stream._tcp.zeta-worker.zeta.svc.cluster.local")
          ? List.of("0 100 9090 pod-0.zeta-worker.zeta.svc.cluster.local.")
          : List.of();
      },
      name -> List.of(),
      new DnsWorkerDiscovery.ResolvConfig(List.of("order.svc.cluster.local", "svc.cluster.local"), 5),
      9090
    );
    assertThat(crossNs.resolve()).containsExactly(new WorkerEndpoint("pod-0.zeta-worker.zeta.svc.cluster.local", 9090));
    assertThat(crossNsQueries).containsExactly(
      "_stream._tcp.zeta-worker.zeta.order.svc.cluster.local",
      "_stream._tcp.zeta-worker.zeta.svc.cluster.local"
    );

    // Un-rooted FQDN with dots >= ndots tries bare name first before search suffixes.
    List<String> fqdnQueries = new ArrayList<>();
    DnsWorkerDiscovery fqdn = new DnsWorkerDiscovery(
      "worker.example.com",
      "stream",
      name -> {
        fqdnQueries.add(name);
        return name.equals("_stream._tcp.worker.example.com") ? List.of("0 100 9090 worker-0.example.com.") : List.of();
      },
      name -> List.of(),
      new DnsWorkerDiscovery.ResolvConfig(List.of("svc.cluster.local"), 2),
      9090
    );
    assertThat(fqdn.resolve()).containsExactly(new WorkerEndpoint("worker-0.example.com", 9090));
    assertThat(fqdnQueries).containsExactly("_stream._tcp.worker.example.com");
  }

  private static final class ScriptedLookup implements DnsWorkerDiscovery.Lookup {

    private List<String> answer = new ArrayList<>();
    private String queried;

    @Override
    public List<String> lookup(String name) {
      queried = name;
      return answer;
    }
  }

  private static final class ThreadWarnAppender extends AppenderBase<ILoggingEvent> {

    private final List<ILoggingEvent> warnings = new CopyOnWriteArrayList<>();
    private final long ownerThreadId;

    private ThreadWarnAppender(long ownerThreadId) {
      this.ownerThreadId = ownerThreadId;
    }

    @Override
    protected void append(ILoggingEvent event) {
      if (Thread.currentThread().getId() == ownerThreadId && event.getLevel().isGreaterOrEqual(Level.WARN)) {
        warnings.add(event);
      }
    }
  }
}
