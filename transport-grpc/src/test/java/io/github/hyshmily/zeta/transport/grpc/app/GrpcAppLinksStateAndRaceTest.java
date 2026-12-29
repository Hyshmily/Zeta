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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** Unit tests for {@link GrpcAppLinks} state gating, greeting race, lock release, and warning cleanup. */
@ZetaUnitTest
class GrpcAppLinksStateAndRaceTest {

  private static final TransportTuning TUNING = new TransportTuning(
    1 << 20,
    64,
    1 << 20,
    256 * 1024,
    30_000L,
    10_000L,
    true,
    7_500L,
    0L
  );

  @Test
  void dropsAllFramesFromRejectedAndUnboundLinks() {
    List<WireFrame> delivered = new ArrayList<>();
    Map<WorkerEndpoint, Consumer<WireFrame>> listeners = new HashMap<>();
    List<WorkerEndpoint> endpoints = List.of(new WorkerEndpoint("w1", 9090), new WorkerEndpoint("w2", 9090));
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    try (
      GrpcAppLinks links = GrpcAppLinks.create(
        "order",
        ZetaAppProperties.DEFAULT_GROUP,
        NodeIdentity.resolve("app-1", 1),
        () -> endpoints,
        () -> PrefixSubscription.WILDCARD,
        delivered::add,
        TUNING,
        0L,
        null,
        (ep, dl) -> {
          listeners.put(ep, dl);
          return GrpcTransport.forChannel(
            new FakeManagedChannel(),
            dl,
            PrefixSubscription.WILDCARD,
            scheduler,
            TUNING.maxInboundMessageBytes()
          );
        },
        scheduler,
        scheduler
      )
    ) {
      links.start();
      Consumer<WireFrame> w1 = listeners.get(endpoints.get(0));
      Consumer<WireFrame> w2 = listeners.get(endpoints.get(1));

      // Unbound non-heartbeat frames are dropped.
      w1.accept(new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 }));
      w1.accept(new WireFrame(new byte[] { WireFrame.TAG_HOT_SNAPSHOT, 1 }));
      w1.accept(new WireFrame(new byte[] { WireFrame.TAG_SYNC, 1 }));
      assertThat(delivered).isEmpty();

      // Bind w1 cleanly, then collide on w2 with the same node id.
      w1.accept(heartbeat("worker-0"));
      assertThat(delivered).hasSize(1);
      w2.accept(heartbeat("worker-0"));
      w2.accept(new WireFrame(new byte[] { WireFrame.TAG_DECISION, 2 }));
      w2.accept(new WireFrame(new byte[] { WireFrame.TAG_HOT_SNAPSHOT, 2 }));
      w2.accept(new WireFrame(new byte[] { WireFrame.TAG_SYNC, 2 }));
      assertThat(delivered).hasSize(1);
    }
  }

  @Test
  void synchronousGreetingInsideConnectRegistersBindingAndDetectsCollisionBeforeDelivery() {
    List<WireFrame> delivered = new ArrayList<>();
    List<String> boundDuringDelivery = new ArrayList<>();
    List<WorkerEndpoint> endpoints = new ArrayList<>(List.of(new WorkerEndpoint("w1", 9090)));
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    GrpcAppLinks[] ref = new GrpcAppLinks[1];
    try (
      GrpcAppLinks links = GrpcAppLinks.create(
        "order",
        ZetaAppProperties.DEFAULT_GROUP,
        NodeIdentity.resolve("app-1", 1),
        () -> endpoints,
        () -> PrefixSubscription.WILDCARD,
        frame -> {
          delivered.add(frame);
          if (ref[0].transport("worker-0") != null) {
            boundDuringDelivery.add("bound");
          }
        },
        TUNING,
        0L,
        null,
        (ep, dl) -> {
          dl.accept(heartbeat("worker-0"));
          dl.accept(new WireFrame(new byte[] { WireFrame.TAG_DECISION, 9 }));
          return GrpcTransport.forChannel(
            new FakeManagedChannel(),
            dl,
            PrefixSubscription.WILDCARD,
            scheduler,
            TUNING.maxInboundMessageBytes()
          );
        },
        scheduler,
        scheduler
      )
    ) {
      ref[0] = links;
      links.start();
      assertThat(links.transport("worker-0")).isNotNull();
      assertThat(delivered).hasSize(2);
      assertThat(boundDuringDelivery).hasSize(2);

      // A second endpoint sending a colliding greeting synchronously inside connect() is rejected.
      endpoints.add(new WorkerEndpoint("w2", 9090));
      links.refresh();
      assertThat(delivered).hasSize(2);
    }
  }

  @Test
  void onNodeRemovedRunsOutsideRefreshLockAndCollisionWarnResetsAfterDetachOrBind() {
    AtomicBoolean reenteredDuringCallback = new AtomicBoolean();
    List<WorkerEndpoint> endpoints = new ArrayList<>(
      List.of(new WorkerEndpoint("w1", 9090), new WorkerEndpoint("w2", 9090))
    );
    Map<WorkerEndpoint, Consumer<WireFrame>> listeners = new HashMap<>();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    Logger logger = (Logger) LoggerFactory.getLogger(GrpcAppLinks.class);
    WarnAppender appender = new WarnAppender(Thread.currentThread().getId());
    appender.start();
    logger.addAppender(appender);
    GrpcAppLinks[] ref = new GrpcAppLinks[1];
    try (
      GrpcAppLinks links = GrpcAppLinks.create(
        "order",
        ZetaAppProperties.DEFAULT_GROUP,
        NodeIdentity.resolve("app-1", 1),
        () -> endpoints,
        () -> PrefixSubscription.WILDCARD,
        frame -> {},
        TUNING,
        0L,
        removed -> {
          // A separate thread calling refresh() must acquire refreshLock immediately without
          // blocking on the thread firing this callback.
          boolean acquired = CompletableFuture.supplyAsync(() -> {
            ref[0].refresh();
            return true;
          })
            .orTimeout(2, TimeUnit.SECONDS)
            .join();
          reenteredDuringCallback.set(acquired && ref[0].transport(removed) == null);
        },
        (ep, dl) -> {
          listeners.put(ep, dl);
          return GrpcTransport.forChannel(
            new FakeManagedChannel(),
            dl,
            PrefixSubscription.WILDCARD,
            scheduler,
            TUNING.maxInboundMessageBytes()
          );
        },
        scheduler,
        scheduler
      )
    ) {
      ref[0] = links;
      links.start();
      listeners.get(new WorkerEndpoint("w1", 9090)).accept(heartbeat("worker-0"));

      // First collision on w2 logs once; repeat is suppressed.
      listeners.get(new WorkerEndpoint("w2", 9090)).accept(heartbeat("worker-0"));
      listeners.get(new WorkerEndpoint("w2", 9090)).accept(heartbeat("worker-0"));
      assertThat(appender.warnings).hasSize(1);

      // Rebinding w1 to a new id invokes onNodeRemoved outside refreshLock.
      listeners.get(new WorkerEndpoint("w1", 9090)).accept(heartbeat("worker-1"));
      assertThat(reenteredDuringCallback.get()).isTrue();

      // Detaching w2 clears collisionWarned so re-adding and colliding again logs a fresh warning.
      endpoints.remove(1);
      links.refresh();
      endpoints.add(new WorkerEndpoint("w2", 9090));
      links.refresh();
      listeners.get(new WorkerEndpoint("w2", 9090)).accept(heartbeat("worker-1"));
      assertThat(appender.warnings).hasSize(2);

      // Clean bind on w2 clears collisionWarned as well.
      listeners.get(new WorkerEndpoint("w2", 9090)).accept(heartbeat("worker-2"));
      listeners.get(new WorkerEndpoint("w2", 9090)).accept(heartbeat("worker-1"));
      assertThat(appender.warnings).hasSize(3);
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void unwrapsFrameBatchAndDropsMalformedBatchWithoutClosingLink() {
    List<WireFrame> delivered = new ArrayList<>();
    Map<WorkerEndpoint, Consumer<WireFrame>> listeners = new HashMap<>();
    WorkerEndpoint endpoint = new WorkerEndpoint("w1", 9090);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    try (
      GrpcAppLinks links = GrpcAppLinks.create(
        "order",
        ZetaAppProperties.DEFAULT_GROUP,
        NodeIdentity.resolve("app-1", 1),
        () -> List.of(endpoint),
        () -> PrefixSubscription.WILDCARD,
        delivered::add,
        TUNING,
        0L,
        null,
        (ep, dl) -> {
          listeners.put(ep, dl);
          return GrpcTransport.forChannel(
            new FakeManagedChannel(),
            dl,
            PrefixSubscription.WILDCARD,
            scheduler,
            TUNING.maxInboundMessageBytes()
          );
        },
        scheduler,
        scheduler
      )
    ) {
      links.start();
      Consumer<WireFrame> inbound = listeners.get(endpoint);
      WireFrame hb = heartbeat("worker-0");
      WireFrame dec = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 7 });
      WireFrame batch = WireCodec.encodeFrameBatch(new WireFrame[] { hb, dec }, 2);

      inbound.accept(batch);
      assertThat(delivered).containsExactly(hb, dec);

      // Malformed TAG_BATCH and TAG_HEARTBEAT are dropped cleanly without disturbing subsequent valid frames.
      inbound.accept(new WireFrame(new byte[] { WireFrame.TAG_BATCH, 2, 1 }));
      inbound.accept(new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }));
      WireFrame dec2 = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 8 });
      inbound.accept(dec2);
      assertThat(delivered).containsExactly(hb, dec, dec2);
    }
  }

  @Test
  void boundHeartbeatFastPathDeliversRepeatedHeartbeatsWithoutRebinding() {
    List<WireFrame> frames = new ArrayList<>();
    Map<WorkerEndpoint, Consumer<WireFrame>> listeners = new HashMap<>();
    WorkerEndpoint endpoint = new WorkerEndpoint("w1", 9090);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    try (
      GrpcAppLinks links = GrpcAppLinks.create(
        "order",
        ZetaAppProperties.DEFAULT_GROUP,
        NodeIdentity.resolve("app-1", 1),
        () -> List.of(endpoint),
        () -> PrefixSubscription.WILDCARD,
        frames::add,
        TUNING,
        0L,
        null,
        (ep, dl) -> {
          listeners.put(ep, dl);
          return GrpcTransport.forChannel(
            new FakeManagedChannel(),
            dl,
            PrefixSubscription.WILDCARD,
            scheduler,
            TUNING.maxInboundMessageBytes()
          );
        },
        scheduler,
        scheduler
      )
    ) {
      links.start();
      Consumer<WireFrame> inbound = listeners.get(endpoint);
      WireFrame hb1 = heartbeat("worker-0");
      WireFrame hb2 = heartbeat("worker-0");
      inbound.accept(hb1);
      inbound.accept(hb2);
      assertThat(frames).containsExactly(hb1, hb2);
      assertThat(links.transport("worker-0")).isNotNull();
    }
  }

  @Test
  void collidingRestartOnAlreadyBoundLinkUnbindsPreviousIdAndNotifiesRemoval() {
    List<String> removed = new ArrayList<>();
    Map<WorkerEndpoint, Consumer<WireFrame>> listeners = new HashMap<>();
    List<WorkerEndpoint> endpoints = List.of(new WorkerEndpoint("w1", 9090), new WorkerEndpoint("w2", 9090));
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    try (
      GrpcAppLinks links = GrpcAppLinks.create(
        "order",
        ZetaAppProperties.DEFAULT_GROUP,
        NodeIdentity.resolve("app-1", 1),
        () -> endpoints,
        () -> PrefixSubscription.WILDCARD,
        frame -> {},
        TUNING,
        0L,
        removed::add,
        (ep, dl) -> {
          listeners.put(ep, dl);
          return GrpcTransport.forChannel(
            new FakeManagedChannel(),
            dl,
            PrefixSubscription.WILDCARD,
            scheduler,
            TUNING.maxInboundMessageBytes()
          );
        },
        scheduler,
        scheduler
      )
    ) {
      links.start();
      Consumer<WireFrame> w1 = listeners.get(endpoints.get(0));
      Consumer<WireFrame> w2 = listeners.get(endpoints.get(1));

      w1.accept(heartbeat("worker-0"));
      w2.accept(heartbeat("worker-1"));
      GrpcTransport w1Transport = links.transport("worker-0");
      assertThat(w1Transport).isNotNull();
      assertThat(links.transport("worker-1")).isNotNull();

      // w2 restarts claiming worker-0, which belongs to w1: its old binding to worker-1 must be cleared.
      w2.accept(heartbeat("worker-0"));
      assertThat(links.transport("worker-0")).isSameAs(w1Transport);
      assertThat(links.transport("worker-1")).isNull();
      assertThat(removed).containsExactly("worker-1");
    }
  }

  private static WireFrame heartbeat(String workerId) {
    return WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, workerId, 1L));
  }

  private static final class WarnAppender extends AppenderBase<ILoggingEvent> {

    private final List<ILoggingEvent> warnings = new CopyOnWriteArrayList<>();
    private final long ownerThreadId;

    private WarnAppender(long ownerThreadId) {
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
