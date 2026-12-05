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
package io.github.hyshmily.zeta.worker.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.ZetaDecision;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.transport.RecordingDecisionSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Delivery routing, rate limiting and the maximum-residency bound. */
class DecisionDispatcherTest {

  /** The node id and epoch every broadcast frame is stamped with. */
  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);

  private RecordingDecisionSink decisionSink;

  private SimpleMeterRegistry meterRegistry;
  private WorkerDetectionMetrics metrics;
  private WorkerBroadcaster broadcaster;
  private DecisionDispatcher dispatcher;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(meterRegistry);
    decisionSink = new RecordingDecisionSink();
    broadcaster = new WorkerBroadcaster(decisionSink, IDENTITY, "order", metrics, 30_000L, 65_536L);
  }

  @AfterEach
  void tearDown() {
    if (dispatcher != null) {
      dispatcher.shutdown();
    }
    meterRegistry.close();
  }

  private DecisionDispatcher dispatcher(int hotRate, int coolRate, int hotBurst, int coolBurst, long maxAgeMs) {
    return dispatcher(hotRate, coolRate, hotBurst, coolBurst, maxAgeMs, DecisionDispatcher.Rollback.NOOP);
  }

  private DecisionDispatcher dispatcher(
    int hotRate,
    int coolRate,
    int hotBurst,
    int coolBurst,
    long maxAgeMs,
    DecisionDispatcher.Rollback abort
  ) {
    DecisionDispatcher dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      hotRate,
      coolRate,
      hotBurst,
      coolBurst,
      maxAgeMs,
      broadcaster,
      metrics,
      abort,
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();
    return dispatcher;
  }

  /**
   * A saturated expiry ({@link Long#MAX_VALUE}) minus a negative monotonic sample overflows to a
   * negative remainder. The wait bound must saturate too; zero would turn a starved lane into a
   * busy spin.
   */
  @Test
  void aFarExpiryKeepsANonZeroWaitUnderANegativeClock() throws Exception {
    Class<?> laneType = Class.forName("io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher$Lane");
    Constructor<?> laneConstructor = laneType.getDeclaredConstructor(int.class, int.class, int.class);
    laneConstructor.setAccessible(true);
    Object lane = laneConstructor.newInstance(1, 1, 1);

    Class<?> pendingType = Class.forName("io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher$Pending");
    Constructor<?> pendingConstructor = pendingType.getDeclaredConstructor(
      String.class,
      long.class,
      long.class,
      boolean.class
    );
    pendingConstructor.setAccessible(true);
    Object pending = pendingConstructor.newInstance("k", 1L, Long.MAX_VALUE, true);
    Field queueField = laneType.getDeclaredField("queue");
    queueField.setAccessible(true);
    @SuppressWarnings("unchecked")
    ArrayBlockingQueue<Object> queue = (ArrayBlockingQueue<Object>) queueField.get(lane);
    queue.add(pending);

    Method nanosToNextEvent = laneType.getDeclaredMethod("nanosToNextEvent", pendingType, long.class);
    nanosToNextEvent.setAccessible(true);

    assertThat((long) nanosToNextEvent.invoke(lane, pending, Long.MIN_VALUE)).isPositive();
  }

  /**
   * The connect-time snapshot is state a session cannot interpret a decision without, so it spends no
   * send token: at one send per second, a snapshot that needed one would wait for the next refill.
   */
  @Test
  void aSnapshotIsPublishedWithoutSpendingASendToken() throws Exception {
    dispatcher = dispatcher(1, 1, 1, 1, 30_000L);
    CountDownLatch published = new CountDownLatch(1);

    dispatcher.submitSnapshot(published::countDown);

    assertThat(published.await(1, TimeUnit.SECONDS)).isTrue();
  }

  /** A snapshot submitted while the drain is stopping has no session left to inform. */
  @Test
  void aSnapshotSubmittedAfterShutdownDoesNotRun() {
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000);
    dispatcher.shutdown();

    AtomicBoolean ran = new AtomicBoolean();
    dispatcher.submitSnapshot(() -> ran.set(true));

    assertThat(ran).isFalse();
  }

  @Test
  void routesBothDecisionTypesToTheFunnel() {
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.hot("h", 1L));
    dispatcher.submit(ZetaDecision.cool("c", 2L));

    await(
      () ->
        meterRegistry.get(WorkerDetectionMetrics.METRIC_DECISIONS_HOT).counter().count() == 1.0d &&
        meterRegistry.get(WorkerDetectionMetrics.METRIC_DECISIONS_COOL).counter().count() == 1.0d,
      2_000
    );
  }

  @Test
  void refusesSubmissionsAfterShutdown() {
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000);
    dispatcher.shutdown();

    dispatcher.submit(ZetaDecision.hot("h", 1L));
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot")).isEqualTo(1.0d);
  }

  /**
   * The drain takes the head out of the queue before it decides anything, so the depth gauge has to
   * count the look-ahead slot as well; otherwise a starved lane would report an empty queue while it
   * still holds a decision.
   */
  @Test
  void aHeadTakenIntoTheLookAheadSlotStillCountsTowardsTheDepth() {
    dispatcher = dispatcher(1, 1, 1, 1, 30_000);
    dispatcher.submit(ZetaDecision.hot("filler", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT) == 1.0d, 2_000);

    dispatcher.submit(ZetaDecision.hot("starved", 2L));

    await(() -> dispatcher.hotDepth() == 1, 2_000);
    assertThat(dispatcher.hotDepth()).isEqualTo(1);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot")).isZero();
  }

  /**
   * Shutdown settles the item the drain parked in its look-ahead slot exactly once. The item is out of
   * the queue, so only the final drain's own slot can account for it.
   */
  @Test
  void shutdownSettlesTheItemTheDrainHeldInItsLookAheadSlot() {
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = dispatcher(1, 1, 1, 1, 30_000, (key, version) -> aborted.add(key + "@" + version));
    dispatcher.submit(ZetaDecision.hot("filler", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT) == 1.0d, 2_000);
    dispatcher.submit(ZetaDecision.hot("starved", 2L));
    await(() -> dispatcher.hotDepth() == 1, 2_000);

    dispatcher.shutdown();

    assertThat(dispatcher.hotDepth()).isZero();
    assertThat(aborted).as("the look-ahead head is rolled back once").containsExactly("starved@2");
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot")).isEqualTo(1.0d);
  }

  /** A promotion is delivered through the same single submission point as any other decision. */
  @Test
  void submitPromotedEntryDelivers() {
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000);
    HE promoted = mock(HE.class);
    when(promoted.key()).thenReturn("p");
    when(promoted.version()).thenReturn(1L);

    dispatcher.submit(promoted);

    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT) == 1.0d, 2_000);
  }

  /** A synchronous refusal is the dispatcher's rollback, not the caller's. */
  @Test
  void submitPromotedEntryReturnsTheSeatWhenTheQueueRefuses() {
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000, (key, version) -> aborted.add(key + "@" + version));
    dispatcher.shutdown();
    HE promoted = mock(HE.class);
    when(promoted.decision()).thenReturn(ZetaDecision.hot("p", 1L));
    when(promoted.key()).thenReturn("p");
    when(promoted.version()).thenReturn(1L);

    dispatcher.submit(promoted);

    assertThat(aborted).containsExactly("p@1");
  }

  /** A saturation refusal returns the promotion's seat; the queue never accepted it. */
  @Test
  void aSaturatedPromotionOfferReturnsTheSeat() throws InterruptedException {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    CountDownLatch firstSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    AtomicInteger broadcasts = new AtomicInteger();
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
      if (broadcasts.incrementAndGet() == 1) {
        firstSendStarted.countDown();
        releaseFirstSend.await(3, TimeUnit.SECONDS);
      }
      return WorkerBroadcaster.Delivery.SENT;
    });
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = new DecisionDispatcher(
      1,
      8,
      1_000_000,
      1_000_000,
      8,
      8,
      30_000,
      funnel,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();
    HE promoted = mock(HE.class);
    when(promoted.decision()).thenReturn(ZetaDecision.hot("refused", 3L));
    when(promoted.key()).thenReturn("refused");
    when(promoted.version()).thenReturn(3L);
    try {
      dispatcher.submit(ZetaDecision.hot("blocker", 1L));
      assertThat(firstSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
      dispatcher.submit(ZetaDecision.hot("queued", 2L));

      dispatcher.submit(promoted);

      assertThat(aborted).containsExactly("refused@3");
    } finally {
      releaseFirstSend.countDown();
    }
  }

  @Test
  void capsTheSendRateAtTheTokenBucket() {
    // 50/s: in 150ms at most ~8 tokens exist, so 20 submissions cannot all reach the wire.
    dispatcher = dispatcher(50, 50, 1, 1, 30_000);
    for (int i = 0; i < 20; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }

    await(() -> meterRegistry.get(WorkerDetectionMetrics.METRIC_DECISIONS_HOT).counter().count() >= 1.0d, 2_000);
    double sent = meterRegistry.get(WorkerDetectionMetrics.METRIC_DECISIONS_HOT).counter().count();
    assertThat(sent).isBetween(1.0d, 12.0d);
    assertThat(decisionSink.sent()).isNotEmpty();
  }

  /**
   * The split decision sequence must converge: a queued HOT must not suppress the COOL of the
   * previous lifecycle. When the HOT fails before it reaches the broker, the Worker aborts the
   * promotion and is cold; the Apps must have received the COOL instead of staying hot until the
   * hard TTL (design decisions: decision delivery).
   */
  @Test
  void aFailedHotDoesNotEraseTheCoolThatWasAlreadySent() throws InterruptedException {
    CountDownLatch fillerStarted = new CountDownLatch(1);
    CountDownLatch releaseFiller = new CountDownLatch(1);
    List<String> sent = new CopyOnWriteArrayList<>();
    List<String> aborted = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      String body = record.cacheKey();
      DecisionKind type = record.kind();
      if ("flip".equals(body) && type == DecisionKind.HOT) {
        throw new RuntimeException("broker down");
      }
      sent.add(body + ":" + type);
      if ("filler".equals(body)) {
        fillerStarted.countDown();
        releaseFiller.await(3, TimeUnit.SECONDS);
      }
    });
    dispatcher = dispatcher(1_000_000, 1_000_000, 8, 8, 30_000, (key, version) -> aborted.add(key + "@" + version));

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.cool("flip", 2L));
    dispatcher.submit(ZetaDecision.hot("flip", 3L));
    releaseFiller.countDown();

    await(() -> aborted.contains("flip@3") && sent.contains("flip:COOL"), 2_000);
    assertThat(sent).as("the COOL reached the cluster before the HOT failed").contains("flip:COOL");
    assertThat(sent).as("the failed HOT never reached the cluster").doesNotContain("flip:HOT");
    assertThat(aborted).containsExactly("flip@3");
  }

  /**
   * Expired decisions are terminal in-memory outcomes; they must not wait for the token bucket to
   * refill before being dropped and rolling back their HOT seat.
   */
  @Test
  void dropsExpiredDecisionsWithoutWaitingForAToken() throws InterruptedException {
    // Hold the first send inside the transport: its burst token is already committed, so the backlog
    // behind it ages past the bound without the submit-to-first-poll race a millisecond bound would
    // depend on.
    CountDownLatch firstSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    decisionSink.onSend(record -> {
      firstSendStarted.countDown();
      releaseFirstSend.await(3, TimeUnit.SECONDS);
    });
    dispatcher = dispatcher(1, 1, 1, 1, 50);
    dispatcher.submit(ZetaDecision.hot("sent", 1L));
    assertThat(firstSendStarted.await(3, TimeUnit.SECONDS)).isTrue();

    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 100L));
    }
    // The blocked send keeps the drain off the backlog, so every queued decision outlives the bound.
    Thread.sleep(150L);
    releaseFirstSend.countDown();

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_EXPIRED, "hot") == 10.0d, 2_000);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_EXPIRED, "hot"))
      .as("only the age bound decides the backlog, and it drops every queued decision")
      .isEqualTo(10.0d);
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT))
      .as("only the first decision took the wire")
      .isEqualTo(1.0d);
  }

  /**
   * A round that only clears terminal decisions is progress. A backlog larger than one lane's work
   * budget must continue immediately instead of waiting for a token those decisions never spend.
   */
  @Test
  void aTerminalBacklogLargerThanTheLaneBudgetDoesNotWaitForAToken() {
    // The first COOL establishes a COOL-state accepted record; the rest are elided in memory. One
    // token per second and a one-item burst leave the bucket empty while the backlog drains.
    dispatcher = new DecisionDispatcher(
      2_000,
      2_000,
      1,
      1,
      1,
      1,
      60_000,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();
    dispatcher.submit(ZetaDecision.cool("k", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL) == 1.0d, 2_000);

    for (int version = 2; version <= 1_502; version++) {
      dispatcher.submit(ZetaDecision.cool("k", version));
    }

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool") == 1_501.0d, 900);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool")).isEqualTo(1_501.0d);
    assertThat(dispatcher.coolDepth()).isZero();
  }

  /**
   * Shutdown spends the tokens that are already available and then hands the remainder to the
   * final drop path; it must not sleep through the join timeout waiting for a refill.
   */
  @Test
  void shutdownDoesNotWaitForTokenRefill() {
    dispatcher = dispatcher(1, 1, 1, 1, 30_000);
    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }

    long start = System.nanoTime();
    dispatcher.shutdown();
    long elapsedMs = (System.nanoTime() - start) / 1_000_000L;

    assertThat(elapsedMs).as("shutdown must not wait for the next token").isLessThan(1_000L);
    assertThat(
      untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT) +
        counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot")
    )
      .as("every queued HOT is either sent or counted as dropped")
      .isEqualTo(10.0d);
  }

  /**
   * A drain blocked in a send must not refill its bucket during the blocked interval: the
   * shutdown contract spends only the tokens that existed when it began, leaving the backlog for
   * the final drop path instead of sending it for the whole join timeout.
   */
  @Test
  void shutdownDoesNotRefillAfterTheDrainBlocksInASend() throws InterruptedException {
    CountDownLatch firstSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    decisionSink.onSend(record -> {
      firstSendStarted.countDown();
      releaseFirstSend.await(5, TimeUnit.SECONDS);
    });
    // One token per second, bucket capped at one: a blocked interval longer than a second is
    // exactly one refill, so the guard's effect is observable.
    dispatcher = dispatcher(1, 1, 1, 1, 30_000);

    dispatcher.submit(ZetaDecision.hot("first", 1L));
    assertThat(firstSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("queued", 2L));

    Thread releaser = new Thread(() -> {
      try {
        Thread.sleep(1_200L);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      releaseFirstSend.countDown();
    });
    releaser.start();
    dispatcher.shutdown();
    releaser.join(3_000L);

    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT))
      .as("only the token held when shutdown began may be spent")
      .isEqualTo(1.0d);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot"))
      .as("the blocked interval must not mint a replacement token")
      .isEqualTo(1.0d);
  }

  @Test
  void dropsDecisionsThatOutliveTheirMaximumResidency() {
    // 5/s with a 20ms age bound: the first send drains the bucket, the next token arrives 200ms
    // later, by which time everything queued behind it is already too old to send.
    dispatcher = dispatcher(5, 5, 1, 1, 20);
    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_EXPIRED, "hot") >= 5.0d, 3_000);
  }

  @Test
  void anExpiredHotDecisionRollsBackItsPromotion() throws InterruptedException {
    List<String> aborted = new CopyOnWriteArrayList<>();
    CountDownLatch sendStarted = new CountDownLatch(1);
    // The first send holds the drain long enough for the decision queued behind it to outlive its
    // 100ms bound; the latch makes "first is already in flight" deterministic.
    decisionSink.onSend(record -> {
      sendStarted.countDown();
      Thread.sleep(200L);
    });
    dispatcher = dispatcher(1_000_000, 1_000_000, 8, 8, 100, (key, version) -> aborted.add(key + "@" + version));

    dispatcher.submit(ZetaDecision.hot("first", 1L));
    assertThat(sendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("late", 2L));

    await(() -> aborted.contains("late@2"), 3_000);
    assertThat(aborted)
      .as("the sent decision keeps its seat; only the expired one is undone")
      .containsExactly("late@2");
  }

  /**
   * A HOT the transport accepted for no session returns its seat: the cluster was not told, so the
   * next report re-promotes and re-sends. Unlike a failed send it does not stop the round, so the
   * rest of the queue keeps draining.
   */
  @Test
  void anUndeliveredHotRollsBackItsPromotion() {
    List<String> aborted = new CopyOnWriteArrayList<>();
    decisionSink.receivers(0);
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000, (key, version) -> aborted.add(key + "@" + version));

    dispatcher.submit(ZetaDecision.hot("p", 1L));
    dispatcher.submit(ZetaDecision.hot("q", 3L));

    await(() -> aborted.contains("p@1") && aborted.contains("q@3"), 3_000);
    assertThat(aborted).as("both HOTs returned their seats").containsExactlyInAnyOrder("p@1", "q@3");
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_UNDELIVERED, "hot")).isEqualTo(2.0d);
    assertThat(meterRegistry.get(WorkerDetectionMetrics.METRIC_DECISIONS_HOT).counter().count())
      .as("no HOT reached a session")
      .isZero();
  }

  @Test
  void shutdownStopsRetryingAFailingBrokerAndRollsBackTheRemainder() {
    List<String> aborted = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      throw new RuntimeException("broker down");
    });
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000, (key, version) -> aborted.add(key));
    for (int i = 0; i < 20; i++) {
      dispatcher.submit(ZetaDecision.hot("h" + i, i + 1L));
    }
    await(() -> !aborted.isEmpty(), 1_000);

    long start = System.nanoTime();
    dispatcher.shutdown();
    long elapsedMs = (System.nanoTime() - start) / 1_000_000L;

    assertThat(elapsedMs).as("a failing send during shutdown must not burn the join timeout").isLessThan(1_000L);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot"))
      .as("one drop per queued decision: attempted-and-failed or discarded by the final drain")
      .isEqualTo(20.0d);
    assertThat(aborted).as("every HOT that never reached the broker returned its seat").hasSize(20);
  }

  /**
   * A COOL that overtakes a still-queued HOT is still sent: the queued HOT may fail, and the
   * demotion is the conservative correction for whatever state the cluster already holds. The
   * obsolete HOT leaves its queue at the head without reaching the wire.
   */
  @Test
  void dropsAnOvertakenHotAndStillSendsTheCool() throws InterruptedException {
    CountDownLatch firstSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    decisionSink.onSend(record -> {
      firstSendStarted.countDown();
      releaseFirstSend.await(3, TimeUnit.SECONDS);
    });
    dispatcher = dispatcher(1, 1_000_000, 1, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(firstSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("k", 2L));
    dispatcher.submit(ZetaDecision.cool("k", 3L));
    releaseFirstSend.countDown();

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL) == 2.0d, 2_000);
    assertThat(dispatcher.hotDepth()).as("the obsolete head left the queue").isZero();
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool")).isZero();
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT)).as("the HOT never reached the wire").isZero();
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL))
      .as("the filler and the corrective COOL were sent")
      .isEqualTo(2.0d);
    assertThat(decisionSink.sent()).hasSize(2);
  }

  /**
   * A COOL whose preceding HOT never reached the wire is still sent when it is a new lifecycle:
   * the cluster may have promoted the key locally after the previous COOL, and this is its only
   * demotion signal. The accepted record does not suppress it.
   */
  @Test
  void aCoolAfterADroppedHotIsStillSent() throws InterruptedException {
    CountDownLatch fillerSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFillerSend = new CountDownLatch(1);
    dispatcher = dispatcher(1, 1_000_000, 1, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("k", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL) == 1.0d, 2_000);
    Thread.sleep(150L);

    decisionSink.onSend(record -> {
      fillerSendStarted.countDown();
      releaseFillerSend.await(3, TimeUnit.SECONDS);
    });

    // Hold the drain inside a COOL send so the HOT and the next COOL are both queued before the
    // round reaches them.
    dispatcher.submit(ZetaDecision.cool("filler", 2L));
    assertThat(fillerSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("k", 3L));
    dispatcher.submit(ZetaDecision.cool("k", 4L));
    releaseFillerSend.countDown();

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool")).isZero();
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot")).isEqualTo(1.0d);
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL))
      .as("k's first COOL, the filler, and k's new-lifecycle COOL")
      .isEqualTo(3.0d);
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT)).isZero();
    assertThat(decisionSink.sent()).hasSize(3);
  }

  /**
   * A duplicate HOT at a version the funnel already accepted describes the promotion the cluster
   * holds hot; dropping it must not return the live seat.
   */
  @Test
  void anAcceptedDuplicateHotDoesNotReturnItsSeat() {
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = dispatcher(1_000_000, 1_000_000, 8, 32, 30_000, (key, version) -> aborted.add(key + "@" + version));

    dispatcher.submit(ZetaDecision.hot("dup", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT) == 1.0d, 2_000);
    dispatcher.submit(ZetaDecision.hot("dup", 1L));

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "hot") == 1.0d, 2_000);
    assertThat(aborted).as("the duplicate's seat is the one already accepted").isEmpty();
  }

  /**
   * A HOT the funnel rejects as superseded never changes the cluster's state, and the transition that
   * outranked it already removed the promotion, so no seat is returned for it.
   */
  @Test
  void aFunnelSupersededHotNeedsNoSeatRollback() {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenReturn(WorkerBroadcaster.Delivery.SUPERSEDED);
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      funnel,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("h", 1L));

    await(() -> dispatcher.hotDepth() == 0, 2_000);
    assertThat(aborted).as("the newer transition owns the seat").isEmpty();
  }

  /**
   * An unexpected failure in the drain round must not kill the only delivery thread: the in-flight
   * HOT returns its seat, and the next queued decision is still delivered.
   */
  @Test
  void anUnexpectedDrainFailureDoesNotKillTheDeliveryThread() {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    AtomicInteger broadcasts = new AtomicInteger();
    List<String> aborted = new CopyOnWriteArrayList<>();
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
      if (broadcasts.incrementAndGet() == 1) {
        throw new IllegalStateException("boom");
      }
      return WorkerBroadcaster.Delivery.SENT;
    });
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      funnel,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("k1", 1L));
    dispatcher.submit(ZetaDecision.hot("k2", 2L));

    await(() -> broadcasts.get() >= 2, 2_000);
    assertThat(broadcasts).as("the drain thread survived the first failure").hasValue(2);
    assertThat(aborted).as("the undelivered HOT returned its seat").contains("k1@1");
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot"))
      .as("the failed decision lands in the delivery ledger")
      .isEqualTo(1.0d);
    assertThat(dispatcher.hotDepth()).isZero();
  }

  /**
   * A refused enqueue must not publish its item or suppress the decision already waiting: the
   * queued version still reaches the funnel and the refused version never enters the queue.
   */
  @Test
  void aRefusedOfferDoesNotSuppressTheDecisionAlreadyQueued() throws InterruptedException {
    CountDownLatch firstSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    List<String> sent = new CopyOnWriteArrayList<>();
    List<String> aborted = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      String body = record.cacheKey();
      Long version = record.decisionVersion();
      sent.add(body + ":" + version);
      firstSendStarted.countDown();
      releaseFirstSend.await(3, TimeUnit.SECONDS);
    });
    dispatcher = new DecisionDispatcher(
      2,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      broadcaster,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();

    // The first decision is a COOL so the broadcaster's same-type debounce cannot elide the HOT
    // under test; the dispatcher's supersede rule is what the test pins.
    dispatcher.submit(ZetaDecision.cool("head", 1L));
    assertThat(firstSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("head", 2L));
    dispatcher.submit(ZetaDecision.hot("head", 3L));
    dispatcher.submit(ZetaDecision.hot("head", 4L));
    releaseFirstSend.countDown();

    await(() -> sent.contains("head:3"), 2_000);
    assertThat(sent).as("the queued version survived the refused newer offer").contains("head:1", "head:3");
    assertThat(sent).as("the refused offer never entered the queue").doesNotContain("head:4");
    assertThat(aborted).as("the dispatcher rolls back a refused HOT itself").contains("head@4");
  }

  /**
   * An older HOT behind a newer pending decision is terminal in memory: it must not take a bounded
   * queue slot only for the drain to drop it later. The newer transition already removed its registry
   * entry, so no seat is returned here.
   */
  @Test
  void anOlderHotBehindANewerPendingDecisionDoesNotTakeAQueueSlot() throws InterruptedException {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    CountDownLatch firstSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    AtomicInteger broadcasts = new AtomicInteger();
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
      if (broadcasts.incrementAndGet() == 1) {
        firstSendStarted.countDown();
        releaseFirstSend.await(3, TimeUnit.SECONDS);
      }
      return WorkerBroadcaster.Delivery.SENT;
    });
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      funnel,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(firstSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("k", 5L));
    dispatcher.submit(ZetaDecision.hot("k", 4L));

    assertThat(dispatcher.hotDepth()).as("only the newer HOT is queued").isEqualTo(1);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot")).isEqualTo(1.0d);
    assertThat(aborted).as("the newer promotion owns the seat").isEmpty();
    releaseFirstSend.countDown();
  }

  /**
   * An older COOL behind a newer COOL is retained as the fallback: if the newer send fails, the
   * older demotion is still queued and travels.
   */
  @Test
  void anOlderCoolBehindANewerCoolIsRetainedAsFallback() throws InterruptedException {
    CountDownLatch fillerSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFiller = new CountDownLatch(1);
    List<Long> sentVersions = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      Long version = record.decisionVersion();
      if (version == 1L) {
        fillerSendStarted.countDown();
        releaseFiller.await(3, TimeUnit.SECONDS);
        return;
      }
      if (version == 5L) {
        throw new RuntimeException("broker down");
      }
      sentVersions.add(version);
    });
    dispatcher = dispatcher(1_000, 1_000_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.cool("k", 5L));
    dispatcher.submit(ZetaDecision.cool("k", 4L));
    assertThat(dispatcher.coolDepth()).as("the older COOL is retained behind the newer").isEqualTo(2);
    releaseFiller.countDown();

    await(() -> sentVersions.contains(4L), 2_000);
    assertThat(sentVersions).as("the newer COOL failed, so the older fallback traveled").contains(4L);
  }

  /**
   * A token-starved head is classified by the funnel's own state machine: a COOL the funnel would
   * elide as redundant leaves the queue instead of blocking the lane until the next token, and the
   * elision is counted in the same bucket the send path uses.
   */
  @Test
  void aTokenStarvedHeadIsElidedByTheFunnelsStateMachine() {
    dispatcher = dispatcher(1, 1, 1, 1, 30_000);
    dispatcher.submit(ZetaDecision.cool("k", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL) == 1.0d, 2_000);

    dispatcher.submit(ZetaDecision.cool("k", 2L));

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool") == 1.0d, 2_000);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "cool")).isZero();
    assertThat(dispatcher.coolDepth()).isZero();
  }

  /**
   * The dispatcher charges only the outcome the funnel returns: an ELIDED decision is not an expiry,
   * even when its queue residency has passed. The funnel owns the classify-before-age order; this
   * pins that the dispatcher does not second-guess its answer.
   */
  @Test
  void anElidedDecisionIsNotReportedExpired() {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenReturn(WorkerBroadcaster.Delivery.ELIDED);
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      8,
      1,
      funnel,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.cool("k", 1L));

    await(() -> dispatcher.coolDepth() == 0, 2_000);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_EXPIRED, "cool"))
      .as("an elided decision is not an expiry")
      .isZero();
  }

  /**
   * A promotion the registry no longer holds is obsolete before the funnel. The report thread can
   * stall between the transition and the submission while the key cools, and the demotion itself may
   * be refused, expired or failed — neither the pending map nor the accepted record then proves the
   * HOT stale. Broadcasting it would leave every App hot for a key the Worker has released.
   */
  @Test
  void aHotWhosePromotionIsNoLongerCurrentIsNotBroadcast() {
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      broadcaster,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      (key, version) -> false
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("cooled", 7L));

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);
    assertThat(aborted).as("the cooling transition already released the seat").isEmpty();
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT)).isZero();
    assertThat(decisionSink.sent()).isEmpty();
  }

  /**
   * A HOT dropped before the wire does not change the accepted record. The lifecycle's COOL must
   * still be sent: the App may have promoted locally, and this is its only demotion signal.
   */
  @Test
  void aCoolThatFollowsADroppedHotIsStillSent() {
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      (key, version) -> false
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("k", 1L));

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);
    dispatcher.submit(ZetaDecision.cool("k", 2L));

    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL) == 1.0d, 2_000);
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL))
      .as("the dropped HOT did not change the accepted record")
      .isEqualTo(1.0d);
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT)).isZero();
    assertThat(decisionSink.sent()).hasSize(1);
  }

  /**
   * The registry probe applies at the drain, not only at submission: a HOT already queued when its
   * key cools must not reach the wire even though no newer decision is pending (its COOL was refused)
   * and no accepted record exists.
   */
  @Test
  void aQueuedHotIsDroppedWhenItsPromotionWasReleasedBeforeTheSend() throws InterruptedException {
    CountDownLatch fillerStarted = new CountDownLatch(1);
    CountDownLatch releaseFiller = new CountDownLatch(1);
    List<String> aborted = new CopyOnWriteArrayList<>();
    AtomicBoolean current = new AtomicBoolean(true);
    decisionSink.onSend(record -> {
      fillerStarted.countDown();
      releaseFiller.await(3, TimeUnit.SECONDS);
    });
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      broadcaster,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      (key, version) -> current.get()
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("k", 2L));
    current.set(false);
    releaseFiller.countDown();

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);
    assertThat(aborted).as("the release already removed the promotion").isEmpty();
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT)).isZero();
  }

  /**
   * A stalled HOT can reach the dispatcher after the COOL that already superseded it. The COOL has
   * no accepted record, so it is sent — the only demotion signal the cluster can receive — and the
   * late HOT is dropped as stale.
   */
  @Test
  void aCoolThatArrivedBeforeItsSupersededHotIsSent() throws InterruptedException {
    CountDownLatch fillerStarted = new CountDownLatch(1);
    CountDownLatch releaseFiller = new CountDownLatch(1);
    List<String> sent = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      String body = record.cacheKey();
      sent.add(body);
      if ("filler".equals(body)) {
        fillerStarted.countDown();
        releaseFiller.await(3, TimeUnit.SECONDS);
      }
    });
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.cool("k", 6L));
    dispatcher.submit(ZetaDecision.hot("k", 5L));
    releaseFiller.countDown();

    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL) == 2.0d, 2_000);
    assertThat(sent).containsExactly("filler", "k");
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool")).isZero();
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT)).isZero();
  }

  /**
   * A COOL with no accepted record is the only demotion signal a locally promoted App can receive,
   * so it is sent rather than elided as a ghost.
   */
  @Test
  void aCoolWithoutAnAcceptedRecordIsSent() {
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("k", 2L));

    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL) == 1.0d, 2_000);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool")).isZero();
    assertThat(decisionSink.sent()).hasSize(1);
  }

  /**
   * A COOL behind a newer HOT yields the round, but a failed HOT must not erase it: the next round
   * still attempts the demotion, which is the correction for whatever state the cluster holds.
   */
  @Test
  void aCoolBehindAFailedHotIsStillAttempted() {
    AtomicInteger sendAttempts = new AtomicInteger();
    decisionSink.onSend(record -> {
      sendAttempts.incrementAndGet();
      throw new RuntimeException("broker down");
    });
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.hot("k", 11L));
    dispatcher.submit(ZetaDecision.cool("k", 10L));

    await(() -> sendAttempts.get() == 2, 2_000);
    assertThat(sendAttempts).as("the HOT failed, so the COOL is the corrective send").hasValue(2);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool")).isZero();
  }

  /**
   * A COOL already superseded by a pending HOT yields the round to the HOT lane when it can send:
   * the HOT is accepted first, and the next pass drops the demotion as superseded. The opposite
   * order demotes and re-promotes every App for a state that never changed.
   */
  @Test
  void aSupersededCoolYieldsTheRoundToItsPendingHot() throws InterruptedException {
    CountDownLatch fillerSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFillerSend = new CountDownLatch(1);
    List<String> sent = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      String body = record.cacheKey();
      DecisionKind type = record.kind();
      sent.add(body + ":" + type);
      if ("filler".equals(body)) {
        fillerSendStarted.countDown();
        releaseFillerSend.await(3, TimeUnit.SECONDS);
      }
    });
    dispatcher = dispatcher(1_000_000, 1_000_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.hot("k", 11L));
    dispatcher.submit(ZetaDecision.cool("k", 10L));
    releaseFillerSend.countDown();

    await(() -> sent.size() == 2 && counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "cool") == 1.0d, 2_000);
    assertThat(sent).containsExactly("filler:COOL", "k:HOT");
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL))
      .as("the obsolete demotion never reached the wire")
      .isEqualTo(1.0d);
  }

  /**
   * An equal-version duplicate is elided at submission without taking a queue slot or displacing the
   * pending item. The single COOL head still sees the newer HOT through its exact supersede bit and
   * yields, instead of sending a demotion the HOT would immediately undo.
   */
  @Test
  void anEqualVersionDuplicateStillYieldsTheCoolHeadToTheNewerHot() throws InterruptedException {
    CountDownLatch fillerSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFillerSend = new CountDownLatch(1);
    List<String> sent = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      String body = record.cacheKey();
      DecisionKind type = record.kind();
      sent.add(body + ":" + type);
      if ("filler".equals(body)) {
        fillerSendStarted.countDown();
        releaseFillerSend.await(3, TimeUnit.SECONDS);
      }
    });
    dispatcher = dispatcher(1_000_000, 1_000_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.submit(ZetaDecision.hot("k", 3L));
    releaseFillerSend.countDown();

    await(
      () -> sent.contains("k:HOT") && counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "cool") == 1.0d,
      2_000
    );
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool"))
      .as("the duplicate never reached a queue")
      .isEqualTo(1.0d);
    assertThat(sent).as("no COOL for k demotes before the newer HOT").containsExactly("filler:COOL", "k:HOT");
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_COOL)).isEqualTo(1.0d);
  }

  /**
   * A superseded COOL yields at most one round. When the newer HOT sits deeper than one hot-lane
   * burst, an unbounded yield would hold every unrelated demotion behind that single key; the
   * second round sends the COOL so the cool lane keeps releasing seats.
   */
  @Test
  void aSupersededCoolYieldsOnlyOneRoundToADeepHot() throws InterruptedException {
    CountDownLatch fillerSendStarted = new CountDownLatch(1);
    CountDownLatch releaseFillerSend = new CountDownLatch(1);
    List<String> sent = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      String body = record.cacheKey();
      DecisionKind type = record.kind();
      sent.add(body + ":" + type);
      if ("filler".equals(body)) {
        fillerSendStarted.countDown();
        releaseFillerSend.await(3, TimeUnit.SECONDS);
      }
    });
    dispatcher = dispatcher(1_000_000, 1_000_000, 1, 2, 30_000);

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerSendStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.submit(ZetaDecision.cool("u", 3L));
    dispatcher.submit(ZetaDecision.hot("h1", 4L));
    dispatcher.submit(ZetaDecision.hot("h2", 5L));
    dispatcher.submit(ZetaDecision.hot("k", 6L));
    releaseFillerSend.countDown();

    await(() -> sent.contains("k:HOT") && sent.contains("u:COOL"), 2_000);
    assertThat(sent.indexOf("u:COOL"))
      .as("an unrelated demotion must not wait for every HOT ahead of its key")
      .isLessThan(sent.indexOf("k:HOT"));
  }

  /**
   * A failed HOT must not leave an accepted record that suppresses its COOL: the conservative
   * correction is sent because the cluster may hold hot state from local promotion or an earlier
   * lifecycle.
   */
  @Test
  void aFailedHotStillLetsItsCoolTravel() {
    List<String> sent = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      DecisionKind type = record.kind();
      String body = record.cacheKey();
      if (type == DecisionKind.HOT) {
        throw new RuntimeException("broker down");
      }
      sent.add(body + ":" + type);
    });
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      (key, version) -> version != 1L
    );
    dispatcher.start();

    // v1 has no accepted record and is superseded; it never touches the wire or the record.
    dispatcher.submit(ZetaDecision.hot("k", 1L));
    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);

    // v3 is a new lifecycle whose publish fails. Its COOL must still travel.
    dispatcher.submit(ZetaDecision.hot("k", 3L));
    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_DROPPED, "hot") == 1.0d, 2_000);
    dispatcher.submit(ZetaDecision.cool("k", 4L));

    await(() -> sent.contains("k:COOL"), 2_000);
    assertThat(sent).contains("k:COOL");
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool"))
      .as("the tombstone from the superseded HOT must not elide the corrective COOL")
      .isZero();
  }

  /**
   * An older HOT never suppresses a COOL from a newer lifecycle: the COOL's version already
   * outranks it, so the demotion travels and the HOT is dropped.
   */
  @Test
  void anOlderHotDoesNotSuppressANewerCool() throws InterruptedException {
    CountDownLatch fillerStarted = new CountDownLatch(1);
    CountDownLatch releaseFiller = new CountDownLatch(1);
    List<String> sent = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      String body = record.cacheKey();
      sent.add(body);
      if ("filler".equals(body)) {
        fillerStarted.countDown();
        releaseFiller.await(3, TimeUnit.SECONDS);
      }
    });
    dispatcher = dispatcher(1_000_000, 1_000_000, 8, 32, 30_000);

    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    assertThat(fillerStarted.await(3, TimeUnit.SECONDS)).isTrue();
    dispatcher.submit(ZetaDecision.cool("k", 13L));
    dispatcher.submit(ZetaDecision.hot("k", 10L));
    releaseFiller.countDown();

    await(() -> sent.contains("k"), 2_000);
    assertThat(sent).as("the COOL belongs to a newer lifecycle and must travel").contains("k");
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_ELIDED, "cool")).isZero();
  }

  /**
   * A HOT that becomes terminal while its lane is token-starved leaves without waiting for the next
   * token. The probe turns false on the first call after the starvation begins, simulating the
   * registry releasing the promotion after the drain's own peek found it current.
   */
  @Test
  void aHotThatGoesStaleWhileTokenStarvedLeavesWithoutAToken() {
    AtomicInteger probes = new AtomicInteger();
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1,
      1_000_000,
      8,
      32,
      30_000,
      broadcaster,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      (key, version) -> probes.getAndIncrement() == 0
    );
    dispatcher.start();

    // Spend the lane's cold-start token so the target HOT starts starved.
    dispatcher.submit(ZetaDecision.hot("filler", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT) == 1.0d, 2_000);
    probes.set(0);

    dispatcher.submit(ZetaDecision.hot("stale", 2L));

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);
    assertThat(aborted).as("the release already removed the promotion").isEmpty();
    assertThat(dispatcher.hotDepth()).isZero();
  }

  /**
   * An Error kills the drain thread. The dispatcher must mark itself stopped in that path too, or
   * later submissions keep filling queues that no one drains and leak HOT seats.
   */
  @Test
  void anErrorStopsTheDispatcherAndRefusesLaterSubmissions() {
    decisionSink.onSend(record -> {
      throw new AssertionError("fatal send failure");
    });
    dispatcher = dispatcher(1_000, 1_000, 8, 32, 30_000L);

    dispatcher.submit(ZetaDecision.hot("k", 1L));
    await(() -> !dispatcher.isRunning(), 5_000L);
    assertThat(dispatcher.isRunning()).as("the drain thread died").isFalse();
    dispatcher.submit(ZetaDecision.cool("k", 2L));
  }

  /**
   * Only a submission that satisfies a wait condition wakes the parked drain. A HOT for another key
   * queued behind a token-starved head changes nothing the next round would find, so it costs neither
   * a signal nor another head classification, while a COOL for a lane the drain saw as empty does
   * satisfy one and is delivered immediately.
   */
  @Test
  void onlyTheFactsTheParkedDrainWaitsForWakeIt() throws InterruptedException {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    AtomicInteger probes = new AtomicInteger();
    List<String> sent = new CopyOnWriteArrayList<>();
    when(funnel.settleIfTerminal(anyString(), any(), anyLong(), anyLong(), any())).thenAnswer(invocation -> {
      probes.incrementAndGet();
      return null;
    });
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
      sent.add(invocation.getArgument(0, String.class));
      return WorkerBroadcaster.Delivery.SENT;
    });
    // One HOT per second: after the first round the hot lane is starved for a whole second, so the
    // drain parks on the refill and a wake it should not have received shows up as a head probe.
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1,
      1_000_000,
      1,
      32,
      30_000,
      funnel,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("blocker", 1L));
    // The cold-start token sends the blocker; both lanes are then empty and the drain parks.
    await(() -> sent.contains("blocker"), 2_000);
    Thread.sleep(100L);

    dispatcher.submit(ZetaDecision.hot("a", 2L));
    // The lane was empty when the drain parked, so this submission satisfies WAKE_HOT and the drain
    // classifies the head once before parking on the starved head itself.
    Thread.sleep(100L);
    int parked = probes.get();

    dispatcher.submit(ZetaDecision.hot("b", 3L));
    Thread.sleep(150L);

    assertThat(probes).as("a HOT for another key behind a starved head wakes nobody").hasValue(parked);
    assertThat(sent).as("no HOT behind the head had a send budget").containsExactly("blocker");

    dispatcher.submit(ZetaDecision.cool("cool", 9L));
    await(() -> sent.contains("cool"), 2_000);
    assertThat(sent).as("the COOL satisfied the cool lane's wait condition").contains("cool");
  }

  /**
   * A hot head whose promotion is released after the drain parked must leave without waiting for a
   * token. The probe blocks the post-mask recheck, then reports the promotion gone; the drain's
   * supersede bit / probe read pairs with the submitter's mask read as a Dekker pair.
   */
  @Test
  void aHotReleasedDuringTheParkRecheckLeavesWithoutWaitingForAToken() throws InterruptedException {
    List<String> aborted = new CopyOnWriteArrayList<>();
    CountDownLatch readiness = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean stale = new AtomicBoolean();
    AtomicInteger probes = new AtomicInteger();
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1,
      1_000_000,
      1,
      32,
      30_000,
      broadcaster,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      (key, version) -> {
        if (probes.incrementAndGet() == 2) {
          readiness.countDown();
          try {
            release.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return true;
        }
        return !stale.get();
      }
    );
    dispatcher.start();

    // Spend the lane's only token first, so the target HOT is already starved when the drain starts
    // judging it; the probe then blocks the readiness call that still believes it is current.
    dispatcher.submit(ZetaDecision.hot("filler", 1L));
    await(() -> untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT) == 1.0d, 2_000);
    probes.set(0);

    dispatcher.submit(ZetaDecision.hot("stale", 2L));
    assertThat(readiness.await(2, TimeUnit.SECONDS)).isTrue();
    stale.set(true);
    release.countDown();

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_SUPERSEDED, "hot") == 1.0d, 2_000);
    assertThat(dispatcher.hotDepth()).isZero();
    assertThat(aborted).as("the release already removed the promotion").isEmpty();
  }

  /**
   * An undelivered attempt spent a token and a burst slot even though no session accepted the frame.
   * A disconnected or fully buffered cluster must not turn the drain into an unbounded encode and
   * session fan-out loop that starves the threads clearing the backlog.
   */
  @Test
  void anUndeliveredDecisionIsRateLimitedLikeASentOne() throws InterruptedException {
    decisionSink.receivers(0);
    dispatcher = dispatcher(1, 1, 1, 1, 30_000L);
    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }

    await(() -> counter(WorkerDetectionMetrics.METRIC_DECISIONS_UNDELIVERED, "hot") >= 1.0d, 2_000);
    Thread.sleep(100L);
    assertThat(counter(WorkerDetectionMetrics.METRIC_DECISIONS_UNDELIVERED, "hot"))
      .as("one cold-start token, then the 1/s refill")
      .isEqualTo(1.0d);
    assertThat(untagged(WorkerDetectionMetrics.METRIC_DECISIONS_HOT)).as("no session accepted a frame").isZero();
  }

  /**
   * A snapshot queued before shutdown belongs to a session that is about to close. The final drain
   * drops it rather than walking the whole HOT set into a vanishing peer and holding the join.
   */
  @Test
  void shutdownDoesNotPublishASnapshotQueuedBeforeIt() throws InterruptedException {
    CountDownLatch sendStarted = new CountDownLatch(1);
    CountDownLatch releaseSend = new CountDownLatch(1);
    decisionSink.onSend(record -> {
      sendStarted.countDown();
      releaseSend.await(3, TimeUnit.SECONDS);
    });
    dispatcher = dispatcher(1_000, 1_000, 8, 8, 30_000L);
    dispatcher.submit(ZetaDecision.hot("blocker", 1L));
    assertThat(sendStarted.await(3, TimeUnit.SECONDS)).isTrue();

    AtomicBoolean published = new AtomicBoolean();
    dispatcher.submitSnapshot(() -> published.set(true));
    dispatcher.shutdown();
    releaseSend.countDown();

    assertThat(published).isFalse();
  }

  /** A shutdown that beats start leaves the dispatcher permanently stopped. */
  @Test
  void aShutdownBeforeStartRefusesALaterStart() {
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      8,
      8,
      8,
      8,
      30_000L,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS
    );

    dispatcher.shutdown();

    assertThatThrownBy(dispatcher::start).isInstanceOf(IllegalStateException.class);
  }

  /**
   * Superseding a decision behind the head changes nothing the parked drain will find at the head, so
   * it sets no wake bit. Only the head itself can become terminal without a lane becoming non-empty.
   */
  @Test
  void aNonHeadSupersedeDoesNotWakeTheParkedDrain() throws InterruptedException {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    AtomicInteger classifications = new AtomicInteger();
    when(funnel.settleIfTerminal(anyString(), any(), anyLong(), anyLong(), any())).thenAnswer(invocation -> {
      classifications.incrementAndGet();
      return null;
    });
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenReturn(WorkerBroadcaster.Delivery.SENT);
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1,
      1_000_000,
      1,
      32,
      30_000,
      funnel,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("head", 1L));
    await(() -> dispatcher.hotDepth() == 0, 2_000);
    Thread.sleep(100L);

    // The new head wakes the drain, is token-starved and classified once, then parks again.
    dispatcher.submit(ZetaDecision.hot("a", 2L));
    Thread.sleep(100L);
    int parked = classifications.get();

    dispatcher.submit(ZetaDecision.hot("u", 3L));
    dispatcher.submit(ZetaDecision.hot("u", 4L));
    Thread.sleep(150L);

    assertThat(classifications).as("superseding a queued non-head wakes nobody").hasValue(parked);
  }

  /**
   * A head offered after the readiness test but before the mask is published must be seen by the
   * post-mask re-check. Producers only offer to the queue, so reading the drain-only look-ahead slot
   * again made the new head invisible and parked the drain until an unrelated decision arrived.
   */
  @Test
  @SuppressWarnings({ "rawtypes", "unchecked" })
  void aHeadOfferedWhileTheMaskIsPublishedWakesTheDrain() throws Exception {
    dispatcher = new DecisionDispatcher(
      1,
      1,
      1_000_000,
      1_000_000,
      8,
      8,
      30_000,
      mock(WorkerBroadcaster.class),
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS
    );
    Object hotLane = field(DecisionDispatcher.class, dispatcher, "hotLane");
    Class<?> laneType = Class.forName("io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher$Lane");
    Field queueField = laneType.getDeclaredField("queue");
    queueField.setAccessible(true);
    Class<?> pendingType = Class.forName("io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher$Pending");
    Constructor<?> pendingConstructor = pendingType.getDeclaredConstructor(
      String.class,
      long.class,
      long.class,
      boolean.class
    );
    pendingConstructor.setAccessible(true);
    Object pending = pendingConstructor.newInstance("k", 1L, Long.MAX_VALUE, true);
    ArrayBlockingQueue racing = new ArrayBlockingQueue(1) {
      private boolean first = true;

      @Override
      public Object poll() {
        if (first) {
          first = false;
          // The first poll observes emptiness; the head arrives before the mask is published.
          super.offer(pending);
          return null;
        }
        return super.poll();
      }
    };
    queueField.set(hotLane, racing);
    Field running = DecisionDispatcher.class.getDeclaredField("running");
    running.setAccessible(true);
    running.setBoolean(dispatcher, true);
    Method awaitWork = DecisionDispatcher.class.getDeclaredMethod("awaitWork");
    awaitWork.setAccessible(true);

    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Future<Object> awaiting = pool.submit(() -> awaitWork.invoke(dispatcher));
      assertThat(awaiting.get(1, TimeUnit.SECONDS)).isEqualTo(true);
    } finally {
      pool.shutdownNow();
    }
  }

  private static Object field(Class<?> owner, Object target, String name) throws Exception {
    Field field = owner.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private double counter(String name, String type) {
    return meterRegistry.get(name).tag("type", type).counter().count();
  }

  private double untagged(String name) {
    return meterRegistry.get(name).counter().count();
  }

  private static void await(BooleanSupplier condition, long timeoutMs) {
    long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      try {
        Thread.sleep(10L);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }
}
