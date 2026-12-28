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
package io.github.hyshmily.zeta.sync.worker;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.heat.CoolContext;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.HeatContext;
import io.github.hyshmily.zeta.heat.HeatContextFactory;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.HeatListener;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.heat.HotContext;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The connect-time HOT snapshot: a complete sequence grants the Worker's live set and revokes the
 * leases it did not list, a partial one only grants, and a broken one reconciles nothing.
 *
 * <p>Every grant and every revocation is applied on the ordered per-key dispatcher, so the
 * assertions wait for the dispatcher rather than for the transport call to return.
 */
@ZetaContractTest
class WorkerListenerSnapshotTest {

  private static final String NODE = "worker-1";
  private static final String APP = "app";
  private static final long EPOCH = 1L;

  private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

  /** Handler-observed transitions in order, as {@code hot:key} / {@code cool:key}. */
  private final List<String> events = new CopyOnWriteArrayList<>();

  private HeatDirectory heat;
  private HeatContextFactory contexts;
  private HeatPolicy handler;
  private WorkerListener listener;

  @BeforeEach
  void setUp() {
    heat = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    handler = new HeatPolicy() {
      @Override
      public void onHot(HotContext context) {
        events.add("hot:" + context.decision().key());
      }

      @Override
      public void onCool(CoolContext context) {
        events.add("cool:" + context.decision().key());
      }
    };
    contexts = new HeatContextFactory() {
      @Override
      public HotContext hot(
        WorkerDecision decision,
        boolean newlyHot,
        HeatLease lease,
        HeatLease replacedLease,
        boolean fromSnapshot
      ) {
        return (HotContext) context(HotContext.class, decision, newlyHot, fromSnapshot);
      }

      @Override
      public CoolContext cool(
        WorkerDecision decision,
        HeatLease endedLease,
        HeatLease.EndReason endReason,
        boolean fromSnapshot
      ) {
        return (CoolContext) context(CoolContext.class, decision, false, fromSnapshot);
      }
    };
    listener = newListener(new DecisionProperties());
  }

  @AfterEach
  void tearDown() {
    listener.destroy();
    scheduler.shutdownNow();
  }

  @Test
  void aCompleteSnapshotGrantsItsKeysAndEndsTheLeasesItDidNotList() {
    // A COOL the App never received: the lease survives until the snapshot's difference check.
    seededLease("missed-cool");

    listener.onSnapshot(frame(1L, 0, true, new HotSnapshot.Entry("fresh", 3L)));

    await(() -> heat.isClusterHot("fresh"));
    await(() -> events.contains("hot:fresh") && events.contains("cool:missed-cool"));
    assertThat(heat.isClusterHot("missed-cool")).isFalse();
    // The two keys dispatch independently, so only their presence is ordered by this test.
    assertThat(events).containsExactlyInAnyOrder("hot:fresh", "cool:missed-cool");
  }

  @Test
  void aPartialSnapshotGrantsButReconcilesNothing() {
    seededLease("missed-cool");

    listener.onSnapshot(frame(1L, 0, false, new HotSnapshot.Entry("fresh", 3L)));
    await(() -> heat.isClusterHot("fresh"));

    assertThat(heat.isClusterHot("missed-cool"))
      .as("a chunk that is not the last one cannot prove a key absent")
      .isTrue();
  }

  @Test
  void anOutOfOrderChunkReconcilesNothing() {
    seededLease("missed-cool");

    listener.onSnapshot(frame(1L, 0, false, new HotSnapshot.Entry("fresh", 3L)));
    // The chunk between them was lost: its keys would be revoked as absent.
    listener.onSnapshot(frame(1L, 2, true, new HotSnapshot.Entry("later", 4L)));

    await(() -> events.contains("hot:fresh") && events.contains("hot:later"));
    assertThat(heat.isClusterHot("missed-cool")).isTrue();
    assertThat(events)
      .as("nothing was reconciled, so the only transitions are the two grants")
      .containsExactlyInAnyOrder("hot:fresh", "hot:later");
  }

  @Test
  void aMismatchedFenceVersionBreaksTheSequenceAndReconcilesNothing() {
    seededLease("missed-cool");

    listener.onSnapshot(
      WireCodec.encodeHotSnapshot(
        new HotSnapshot(1L, NODE, EPOCH, 9L, 0, false, List.of(new HotSnapshot.Entry("fresh", 3L)), APP)
      )
    );
    listener.onSnapshot(
      WireCodec.encodeHotSnapshot(
        new HotSnapshot(1L, NODE, EPOCH, 10L, 1, true, List.of(new HotSnapshot.Entry("later", 4L)), APP)
      )
    );

    await(() -> events.contains("hot:fresh") && events.contains("hot:later"));
    assertThat(heat.isClusterHot("missed-cool")).isTrue();
    assertThat(events).containsExactlyInAnyOrder("hot:fresh", "hot:later");
  }

  /**
   * A HOT of this incarnation parked on start jitter is queued, not leased: a difference check that
   * only asks the lease table would find nothing to end, and the parked grant would resurrect a key
   * the snapshot proves cold — permanently, because a HOT lease never expires. The revocation
   * therefore covers the dispatcher's pending keys and runs after the grant it ends.
   */
  @Test
  void aQueuedHotIsEndedByTheSnapshotThatDidNotListIt() {
    DecisionProperties parked = new DecisionProperties();
    parked.setJitter(Duration.ofMillis(300));
    listener = newListener(parked);

    listener.onFrame(WireCodec.encodeDecision("queued", DecisionKind.HOT, 3L, EPOCH, 1L, NODE, APP));
    listener.onSnapshot(frame(1L, 0, true, new HotSnapshot.Entry("fresh", 3L)));

    await(() -> events.contains("cool:queued"));
    assertThat(events)
      .as("the parked grant applies first, and the snapshot ends it afterwards")
      .containsSubsequence("hot:queued", "cool:queued");
    assertThat(heat.isClusterHot("queued")).isFalse();
    await(() -> heat.isClusterHot("fresh"));
    assertThat(heat.isClusterHot("fresh")).isTrue();
  }

  /**
   * The age bound is not gated on the entry count. One abandoned assembly is one map entry however
   * many keys it holds, so a sweep that only ran above the cap would never revisit it: a downlink
   * that died mid-walk would pin the keys it had already collected for the life of the process.
   */
  @Test
  void anAbandonedAssemblyIsDroppedByItsAgeBoundEvenWhenItIsTheOnlyOne(VirtualClock clock) {
    seededLease("missed-cool");

    // A chunk that is not the last one leaves the assembly behind; the link then dies.
    listener.onSnapshot(frame(1L, 0, false, new HotSnapshot.Entry("a", 2L)));
    await(() -> heat.isClusterHot("a"));

    clock.advanceMono(Duration.ofSeconds(61));

    // Any later chunk re-runs the sweep, whether or not it belongs to that sequence.
    listener.onSnapshot(frame(2L, 0, false, new HotSnapshot.Entry("b", 2L)));

    // A late chunk of the pruned sequence still grants, but proves nothing absent.
    listener.onSnapshot(frame(1L, 1, true, new HotSnapshot.Entry("c", 2L)));

    await(() -> events.contains("hot:c"));
    assertThat(heat.isClusterHot("missed-cool"))
      .as("a pruned sequence cannot reconcile, so it revokes no lease")
      .isTrue();
  }

  /** A closed listener ignores a snapshot: no grant, no prewarm, no business callback. */
  @Test
  void aSnapshotAfterDestroyGrantsNothing() {
    listener.destroy();

    listener.onSnapshot(frame(1L, 0, true, new HotSnapshot.Entry("fresh", 3L)));

    assertThat(heat.isClusterHot("fresh")).isFalse();
    assertThat(events).isEmpty();
  }

  /**
   * A chunk already parked on the dispatcher is state this node holds for the incarnation even
   * though the lease table cannot show it yet. A sequence abandoned by a dropped link leaves such a
   * chunk behind, and the reconnect's complete snapshot must still end the key it carries — asking
   * only the lease table found nothing to revoke and let the parked grant land afterwards as a
   * ghost HOT that never expires.
   */
  @Test
  void aParkedChunkOfAnAbandonedSequenceIsEndedByTheNextCompleteSnapshot() {
    DecisionProperties parked = new DecisionProperties();
    parked.setJitter(Duration.ofMillis(300));
    listener = newListener(parked);

    // Sequence #1 is cut off after chunk 0: its grant for "ghost" is parked, not applied.
    listener.onSnapshot(frame(1L, 0, false, new HotSnapshot.Entry("ghost", 3L)));
    // Sequence #2, same incarnation and complete, no longer lists the key.
    listener.onSnapshot(frame(2L, 0, true, new HotSnapshot.Entry("fresh", 3L)));

    await(() -> events.contains("cool:ghost"));
    assertThat(events)
      .as("the parked grant applies first, and the reconnect's snapshot ends it afterwards")
      .containsSubsequence("hot:ghost", "cool:ghost");
    assertThat(heat.isClusterHot("ghost")).isFalse();
    await(() -> heat.isClusterHot("fresh"));
    assertThat(heat.isClusterHot("fresh")).isTrue();
  }

  /**
   * The recorded epoch only moves forward. Two downlinks of one Worker overlap while a DNS record
   * switches Pods, so an older epoch's frame can arrive after the current one; letting it rewind the
   * record made the current epoch's next snapshot look like a first contact and skip the only pass
   * that can end a parked grant.
   */
  @Test
  void aLateFrameOfAnOlderEpochDoesNotHideTheReconciliationOfTheCurrentOne() {
    DecisionProperties parked = new DecisionProperties();
    parked.setJitter(Duration.ofMillis(300));
    listener = newListener(parked);

    // The current incarnation's chunk 0 parks "ghost" and records epoch 2.
    listener.onSnapshot(frame(1L, 2L, 0, false, new HotSnapshot.Entry("ghost", 3L)));
    // A frame of the previous incarnation arrives late, from the overlapping connection.
    listener.onFrame(WireCodec.encodeDecision("stale", DecisionKind.HOT, 1L, 1L, 1L, NODE, APP));
    // The current incarnation's complete set no longer lists the parked key.
    listener.onSnapshot(frame(2L, 2L, 0, true, new HotSnapshot.Entry("fresh", 3L)));

    await(() -> events.contains("cool:ghost"));
    assertThat(heat.isClusterHot("ghost")).isFalse();
    await(() -> heat.isClusterHot("fresh"));
  }

  private WorkerListener newListener(DecisionProperties properties) {
    // A non-empty listener list makes the notification branch run alongside the handler.
    return new WorkerListener(
      properties,
      scheduler,
      heat,
      handler,
      List.of(new HeatListener() {}),
      contexts,
      null,
      APP
    );
  }

  /**
   * Seeds a lease the way production does — through the listener — so the node also records the
   * incarnation. A lease written straight into {@link HeatDirectory} would leave {@code seenEpochs}
   * empty, and the snapshot then treats the epoch as a first contact by design.
   */
  private void seededLease(String key) {
    listener.onFrame(WireCodec.encodeDecision(key, DecisionKind.HOT, 1L, EPOCH, 1L, NODE, APP));
    await(() -> heat.isClusterHot(key) && events.contains("hot:" + key));
    events.clear();
  }

  private static WireFrame frame(long snapshotId, int chunkIndex, boolean last, HotSnapshot.Entry... entries) {
    return frame(snapshotId, EPOCH, chunkIndex, last, entries);
  }

  private static WireFrame frame(
    long snapshotId,
    long epoch,
    int chunkIndex,
    boolean last,
    HotSnapshot.Entry... entries
  ) {
    return WireCodec.encodeHotSnapshot(
      new HotSnapshot(snapshotId, NODE, epoch, 9L, chunkIndex, last, List.of(entries), APP)
    );
  }

  /** A context stub for the facts this test's handler reads, without a mocking framework. */
  private static HeatContext context(
    Class<? extends HeatContext> type,
    WorkerDecision decision,
    boolean newlyHot,
    boolean fromSnapshot
  ) {
    return (HeatContext) Proxy.newProxyInstance(
      type.getClassLoader(),
      new Class<?>[] { type },
      (proxy, method, args) ->
        switch (method.getName()) {
          case "decision" -> decision;
          case "newlyHot" -> newlyHot;
          case "fromSnapshot" -> fromSnapshot;
          case "toString" -> "HeatContext[" + decision.key() + "]";
          case "hashCode" -> System.identityHashCode(proxy);
          case "equals" -> proxy == args[0];
          default -> defaultValue(method.getReturnType());
        }
    );
  }

  private static Object defaultValue(Class<?> type) {
    if (!type.isPrimitive()) {
      return null;
    }
    if (type == boolean.class) {
      return false;
    }
    if (type == char.class) {
      return '\0';
    }
    if (type == long.class) {
      return 0L;
    }
    if (type == int.class) {
      return 0;
    }
    if (type == short.class) {
      return (short) 0;
    }
    if (type == byte.class) {
      return (byte) 0;
    }
    if (type == float.class) {
      return 0f;
    }
    if (type == double.class) {
      return 0d;
    }
    return null;
  }

  private static void await(java.util.function.BooleanSupplier condition) {
    Await.until(condition, Duration.ofSeconds(3));
  }
}
