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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.testkit.WorkerDiscoveryContract;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;

/** Unit and contract tests for {@link DiscoveryClientWorkerDiscovery}. */
@ZetaUnitTest
class DiscoveryClientWorkerDiscoveryTest implements WorkerDiscoveryContract {

  @Override
  public WorkerDiscovery validDiscovery() {
    DiscoveryClient client = mock(DiscoveryClient.class);
    when(client.getInstances("zeta-worker")).thenReturn(
      List.of(instance("10.0.0.2", Map.of("zeta.grpc.port", "9091")), instance("10.0.0.1", Map.of()))
    );
    return DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker", client);
  }

  @Override
  public Optional<WorkerDiscovery> failingDiscovery() {
    DiscoveryClient client = mock(DiscoveryClient.class);
    when(client.getInstances("zeta-worker")).thenThrow(new IllegalStateException("registry down"));
    return Optional.of(DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker", client));
  }

  @Test
  void resolvesSortedDeduplicatedEndpointsWithMetadataOverrideAndFallbackPort() {
    DiscoveryClient client = mock(DiscoveryClient.class);
    when(client.getInstances("zeta-worker")).thenReturn(
      List.of(
        instance("10.0.0.2", Map.of("custom.port", "9292")),
        instance("10.0.0.1", Map.of()),
        instance("10.0.0.1", Map.of("custom.port", "9191")),
        instance(" ", Map.of("custom.port", "9393")),
        instance("10.0.0.3", Map.of("custom.port", "not-a-number")),
        instance("10.0.0.4", Map.of("custom.port", "70000"))
      )
    );
    DiscoveryClientWorkerDiscovery discovery = DiscoveryClientWorkerDiscovery.fromUri(
      "discovery://zeta-worker?port-meta=custom.port&default-port=9191",
      client
    );

    assertThat(discovery.isDynamic()).isTrue();
    assertThat(discovery.resolve()).containsExactly(
      new WorkerEndpoint("10.0.0.1", 9191),
      new WorkerEndpoint("10.0.0.2", 9292)
    );
  }

  @Test
  void logsWarnOncePerOutageAndResetsOnRecovery() {
    DiscoveryClient client = mock(DiscoveryClient.class);
    when(client.getInstances("zeta-worker"))
      .thenThrow(new IllegalStateException("down"))
      .thenThrow(new IllegalStateException("still down"))
      .thenReturn(List.of(instance("10.0.0.1", Map.of())))
      .thenThrow(new IllegalStateException("down again"));
    DiscoveryClientWorkerDiscovery discovery = DiscoveryClientWorkerDiscovery.fromUri(
      "discovery://zeta-worker",
      client
    );

    Logger logger = (Logger) LoggerFactory.getLogger(DiscoveryClientWorkerDiscovery.class);
    ThreadWarnAppender appender = new ThreadWarnAppender(Thread.currentThread().getId());
    appender.start();
    logger.addAppender(appender);
    try {
      assertThat(discovery.resolve()).isEmpty();
      assertThat(discovery.resolve()).isEmpty();
      assertThat(appender.warnings).hasSize(1);

      assertThat(discovery.resolve()).containsExactly(new WorkerEndpoint("10.0.0.1", 9090));
      assertThat(discovery.resolve()).isEmpty();
      assertThat(appender.warnings).hasSize(2);
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void rejectsMalformedUrisAndConstructorArguments() {
    DiscoveryClient client = mock(DiscoveryClient.class);
    assertThatThrownBy(() -> DiscoveryClientWorkerDiscovery.fromUri("dns://zeta-worker", client)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> DiscoveryClientWorkerDiscovery.fromUri("discovery://", client)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://user@zeta-worker", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker:9090", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker/path", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker#frag", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?unknown=1", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?port-meta=a&port-meta=b", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?default-port=0", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?default-port=65536", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?default-port=abc", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?port-meta=", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new DiscoveryClientWorkerDiscovery(" ", "zeta.grpc.port", 9090, client)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new DiscoveryClientWorkerDiscovery("zeta-worker", " ", 9090, client)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() ->
      new DiscoveryClientWorkerDiscovery("zeta-worker", "zeta.grpc.port", 0, client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?group=bad!group", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?group=", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?group=a&group=b", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?group-meta=", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?group-meta=a&group-meta=b", client)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      DiscoveryClientWorkerDiscovery.fromUri("discovery://zeta-worker?group=pay", client, 9090, "orders")
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("conflicts with zeta.group");
  }

  @Test
  void filtersInstancesByDefaultAndExplicitGroupWithTrimmedMetadata() {
    DiscoveryClient client = mock(DiscoveryClient.class);
    when(client.getInstances("zeta-worker")).thenReturn(
      List.of(
        instance("10.0.0.1", Map.of()),
        instance("10.0.0.2", Map.of("zeta.group", "  ")),
        instance("10.0.0.3", Map.of("zeta.group", " default ")),
        instance("10.0.0.4", Map.of("zeta.group", " payments ")),
        instance("10.0.0.5", Map.of("zeta.group", "other", "pool", "payments"))
      )
    );

    DiscoveryClientWorkerDiscovery defaultDiscovery = DiscoveryClientWorkerDiscovery.fromUri(
      "discovery://zeta-worker",
      client,
      9090,
      "default"
    );
    assertThat(defaultDiscovery.resolve()).containsExactly(
      new WorkerEndpoint("10.0.0.1", 9090),
      new WorkerEndpoint("10.0.0.2", 9090),
      new WorkerEndpoint("10.0.0.3", 9090)
    );

    DiscoveryClientWorkerDiscovery paymentsDiscovery = DiscoveryClientWorkerDiscovery.fromUri(
      "discovery://zeta-worker",
      client,
      9090,
      "payments"
    );
    assertThat(paymentsDiscovery.resolve()).containsExactly(new WorkerEndpoint("10.0.0.4", 9090));

    DiscoveryClientWorkerDiscovery uriGroupDiscovery = DiscoveryClientWorkerDiscovery.fromUri(
      "discovery://zeta-worker?group=payments",
      client
    );
    assertThat(uriGroupDiscovery.resolve()).containsExactly(new WorkerEndpoint("10.0.0.4", 9090));

    DiscoveryClientWorkerDiscovery customMetaDiscovery = DiscoveryClientWorkerDiscovery.fromUri(
      "discovery://zeta-worker?group=payments&group-meta=pool",
      client,
      9090,
      "payments"
    );
    assertThat(customMetaDiscovery.resolve()).containsExactly(new WorkerEndpoint("10.0.0.5", 9090));
  }

  @Test
  void subscribeNotifyAndUnsubscribeIsolateFailingListeners() throws Exception {
    DiscoveryClient client = mock(DiscoveryClient.class);
    DiscoveryClientWorkerDiscovery discovery = DiscoveryClientWorkerDiscovery.fromUri(
      "discovery://zeta-worker",
      client
    );
    AtomicInteger calls = new AtomicInteger();
    AutoCloseable bad = discovery.subscribe(() -> {
      throw new IllegalStateException("listener boom");
    });
    AutoCloseable good = discovery.subscribe(calls::incrementAndGet);
    try {
      discovery.notifyChanged();
      assertThat(calls.get()).isEqualTo(1);
    } finally {
      bad.close();
      good.close();
    }
    discovery.notifyChanged();
    assertThat(calls.get()).isEqualTo(1);
  }

  private static ServiceInstance instance(String host, Map<String, String> metadata) {
    return new DefaultServiceInstance(host, "zeta-worker", host, 8080, false, metadata);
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
