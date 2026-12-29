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
package io.github.hyshmily.zeta.worker.metrics;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Detection-plane Micrometer meters.
 *
 * <p>Monotonic totals are exposed as {@link FunctionCounter}s backed by {@link LongAdder}s or
 * source counters; live sizes and depths are exposed as {@link Gauge}s. A {@code null} registry
 * uses an empty {@link CompositeMeterRegistry} so call sites never branch on metrics wiring.
 */
public class WorkerDetectionMetrics {

  /** Cool-down trigger tag values. */
  public enum CoolReason {
    LOW_QPS("low_qps"),
    EXPIRE("expire"),
    REPLAY_EXPIRE("replay_expire");

    private final String tag;

    CoolReason(String tag) {
      this.tag = tag;
    }

    public String tag() {
      return tag;
    }
  }

  /** Snapshot export outcome tag values. */
  public enum SnapshotExportOutcome {
    OK("ok"),
    EMPTY("empty"),
    FAILED("failed");

    private final String tag;

    SnapshotExportOutcome(String tag) {
      this.tag = tag;
    }

    public String tag() {
      return tag;
    }
  }

  /** Replay skip reason tag values. */
  public enum ReplaySkipReason {
    ALREADY_HOT("already_hot"),
    UNOWNED("unowned"),
    FILTERED("filtered"),
    UNSUBSCRIBED("unsubscribed"),
    CAPACITY("capacity"),
    STALE("stale");

    private final String tag;

    ReplaySkipReason(String tag) {
      this.tag = tag;
    }

    public String tag() {
      return tag;
    }
  }

  /** Gauge: keys holding a live entry in the window table. */
  public static final String METRIC_WINDOW_TRACKED_KEYS = "zeta.worker.window.tracked.keys";
  /** FunctionCounter tagged {@code reason=stale|capacity}: reclaimed window entries. */
  public static final String METRIC_WINDOW_EVICTIONS = "zeta.worker.window.evictions";
  /** FunctionCounter: new-key admissions rejected at the tracked-key cap. */
  public static final String METRIC_WINDOW_CAPACITY_REJECTIONS = "zeta.worker.window.capacity.rejections";
  /** Gauge: keys currently holding a HOT seat. */
  public static final String METRIC_HOT_ACTIVE = "zeta.worker.hot.active";
  /** Gauge: configured HOT seat capacity. */
  public static final String METRIC_HOT_CAPACITY = "zeta.worker.hot.capacity";
  /** FunctionCounter: promotions refused because every HOT seat was taken. */
  public static final String METRIC_HOT_CAPACITY_REJECTED = "zeta.worker.hot.capacity.rejected";
  /** FunctionCounter: promotions whose HOT decision never reached delivery; seat returned. */
  public static final String METRIC_HOT_ABORTED = "zeta.worker.hot.aborted";
  /** FunctionCounter tagged {@code kind=hot|cool}, {@code outcome=sent|undelivered|dropped|elided|superseded|expired}. */
  public static final String METRIC_DECISIONS = "zeta.worker.decisions";
  /** Gauge tagged {@code kind=hot|cool}: pending decisions in each broadcast lane. */
  public static final String METRIC_BROADCAST_QUEUE_DEPTH = "zeta.worker.broadcast.queue.depth";
  /** FunctionCounter tagged {@code reason=epoch|disabled}: dropped report batches/entries. */
  public static final String METRIC_REPORTS_DROPPED = "zeta.worker.reports.dropped";
  /** Gauge: total valid reported accesses for the tenant in the active sliding window. */
  public static final String METRIC_REPORTS_WINDOW_TOTAL = "zeta.worker.reports.window.total";
  /** Gauge: checks currently linked in the cool-down wheels. */
  public static final String METRIC_COOLING_SCHEDULED = "zeta.worker.cooling.scheduled";
  /** Timer: lateness of due wheel-fired cool-down checks. */
  public static final String METRIC_COOLING_LATENESS = "zeta.worker.cooling.lateness";
  /** FunctionCounter: LOW_QPS re-checks whose window stayed at or above the cool band. */
  public static final String METRIC_COOLING_RECHECK = "zeta.worker.cooling.recheck";
  /** FunctionCounter tagged {@code reason=low_qps|expire|replay_expire}: cool-downs by trigger. */
  public static final String METRIC_COOLING_REASON = "zeta.worker.cooling.reason";
  /** FunctionCounter tagged {@code outcome=ok|empty|failed}: snapshot export attempts. */
  public static final String METRIC_SNAPSHOT_EXPORTS = "zeta.worker.snapshot.exports";
  /** Gauge: organic entry count in the most recent successful snapshot export ({@code Double.NaN} before first export). */
  public static final String METRIC_SNAPSHOT_ENTRIES = "zeta.worker.snapshot.entries";
  /** FunctionCounter: keys promoted into replay hold. */
  public static final String METRIC_REPLAY_PROMOTED = "zeta.worker.replay.promoted";
  /** FunctionCounter: replay-held keys that graduated to normal organic tracking. */
  public static final String METRIC_REPLAY_GRADUATED = "zeta.worker.replay.graduated";
  /** FunctionCounter tagged {@code reason=already_hot|unowned|filtered|unsubscribed|capacity|stale}: skipped replay keys. */
  public static final String METRIC_REPLAY_SKIPPED = "zeta.worker.replay.skipped";
  /** Gauge: keys queued in the active paced replay ({@code 0} when idle). */
  public static final String METRIC_REPLAY_QUEUED = "zeta.worker.replay.queued";
  /** Gauge: live HOT seats still in {@code REPLAY_HOLD}. */
  public static final String METRIC_REPLAY_HOLDING = "zeta.worker.replay.holding";
  /** FunctionCounter tagged {@code rule}: reports clearing the rule's promotion threshold. */
  public static final String METRIC_RULE_MATCHED = "zeta.worker.rule.matched";
  /** FunctionCounter tagged {@code rule}: promotions per rule. */
  public static final String METRIC_RULE_PROMOTED = "zeta.worker.rule.promoted";
  /** FunctionCounter tagged {@code rule}: cool-downs per rule. */
  public static final String METRIC_RULE_COOLED = "zeta.worker.rule.cooled";
  /** FunctionCounter tagged {@code rule}: aborted promotions per rule. */
  public static final String METRIC_RULE_ABORTS = "zeta.worker.rule.aborts";
  /** Gauge tagged {@code rule}: rule-level traffic total in the active sliding window (share-gated rules). */
  public static final String METRIC_RULE_WINDOW_TOTAL = "zeta.worker.rule.window.total";
  /** Gauge tagged {@code rule}: shadow-hot keys bound to a shadow rule. */
  public static final String METRIC_SHADOW_ACTIVE = "zeta.worker.shadow.active";
  /** FunctionCounter tagged {@code rule}: reports clearing a shadow rule's promotion threshold. */
  public static final String METRIC_SHADOW_MATCHED = "zeta.worker.shadow.matched";
  /** FunctionCounter tagged {@code rule}: shadow promotions per shadow rule. */
  public static final String METRIC_SHADOW_PROMOTED = "zeta.worker.shadow.promoted";
  /** FunctionCounter tagged {@code rule}: shadow cool-downs per shadow rule. */
  public static final String METRIC_SHADOW_COOLED = "zeta.worker.shadow.cooled";
  /** Gauge tagged {@code rule}: shadow rule-level traffic total in the active sliding window. */
  public static final String METRIC_SHADOW_WINDOW_TOTAL = "zeta.worker.shadow.window.total";
  /** FunctionCounter: shadow promotions refused because every shadow seat was taken. */
  public static final String METRIC_SHADOW_CAPACITY_REJECTED = "zeta.worker.shadow.capacity.rejected";
  /** Timer: per-report-batch evaluation latency. */
  public static final String METRIC_REPORT_EVAL = "zeta.worker.report.eval";
  /** Gauge: current Worker lifecycle state ({@code 0=WARMING, 1=ACTIVE, 2=DRAINING}). */
  public static final String METRIC_LIFECYCLE_STATE = "zeta.worker.lifecycle.state";
  /** FunctionCounter: keys promoted by the post-warm-up sweep. */
  public static final String METRIC_WARMUP_PROMOTED = "zeta.worker.warmup.promoted";

  private static final String DEFAULT_APP_NAME = "default";

  private final MeterRegistry registry;
  private final String appName;
  private final DecisionCounters undeliveredDecisions;
  private final DecisionCounters supersededDecisions;
  private final DecisionCounters droppedDecisions;
  private final DecisionCounters expiredDecisions;
  private final DecisionCounters elidedDecisions;
  private final DecisionCounters sentDecisions;
  private final LongAdder epochDroppedReports = new LongAdder();
  private final LongAdder disabledReports = new LongAdder();
  private final LongAdder abortedPromotions = new LongAdder();
  private final LongAdder lowQpsCools = new LongAdder();
  private final LongAdder warmupPromoted = new LongAdder();
  private final LongAdder expireCools = new LongAdder();
  private final LongAdder replayExpireCools = new LongAdder();
  private final LongAdder snapshotExportsOk = new LongAdder();
  private final LongAdder snapshotExportsEmpty = new LongAdder();
  private final LongAdder snapshotExportsFailed = new LongAdder();
  private final LongAdder replayPromoted = new LongAdder();
  private final LongAdder replayGraduated = new LongAdder();
  private final LongAdder replaySkippedAlreadyHot = new LongAdder();
  private final LongAdder replaySkippedUnowned = new LongAdder();
  private final LongAdder replaySkippedFiltered = new LongAdder();
  private final LongAdder replaySkippedUnsubscribed = new LongAdder();
  private final LongAdder replaySkippedCapacity = new LongAdder();
  private final LongAdder replaySkippedStale = new LongAdder();
  private final LongAdder rechecks = new LongAdder();
  private final Timer coolingLateness;
  private final Timer reportEval;

  private volatile double snapshotEntries = Double.NaN;

  @GuardedBy("this")
  private final Map<String, List<Meter.Id>> ruleMeters = new HashMap<>();

  @GuardedBy("this")
  private final Map<String, Meter.Id> ruleWindowMeters = new HashMap<>();

  @GuardedBy("this")
  private final Map<String, List<Meter.Id>> shadowMeters = new HashMap<>();

  @GuardedBy("this")
  private final Map<String, Meter.Id> shadowWindowMeters = new HashMap<>();

  @GuardedBy("this")
  private boolean shadowCapacityBound;

  @GuardedBy("this")
  private boolean metersBound;

  @GuardedBy("this")
  private boolean replayMetersBound;

  /**
   * Creates detection meters tagged with {@code app=default}.
   *
   * @param registry Micrometer registry, or {@code null} for a no-op registry
   */
  public WorkerDetectionMetrics(@Nullable MeterRegistry registry) {
    this(registry, DEFAULT_APP_NAME);
  }

  /**
   * Creates detection meters tagged with {@code app=<appName>}.
   *
   * @param registry Micrometer registry, or {@code null} for a no-op registry
   * @param appName  tenant application name
   */
  public WorkerDetectionMetrics(@Nullable MeterRegistry registry, String appName) {
    this.registry = registry != null ? registry : new CompositeMeterRegistry();
    this.appName = appName;
    MeterRegistry reg = this.registry;
    this.sentDecisions = decisionCounters(reg, appName, "sent", "Decisions accepted by at least one App session");
    this.undeliveredDecisions = decisionCounters(reg, appName, "undelivered", "Decisions accepted by no App session");
    this.droppedDecisions = decisionCounters(
      reg,
      appName,
      "dropped",
      "Decisions dropped on publish failure, saturation, or shutdown"
    );
    this.elidedDecisions = decisionCounters(
      reg,
      appName,
      "elided",
      "Decisions elided because cluster wire state would not change"
    );
    this.supersededDecisions = decisionCounters(
      reg,
      appName,
      "superseded",
      "Decisions superseded by a newer version for the key"
    );
    this.expiredDecisions = decisionCounters(
      reg,
      appName,
      "expired",
      "Decisions dropped after exceeding queue residency limit"
    );

    registerCounter(
      reg,
      appName,
      METRIC_REPORTS_DROPPED,
      epochDroppedReports,
      "reason",
      "epoch",
      "reports",
      "Report batches dropped by the incarnation epoch fence"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPORTS_DROPPED,
      disabledReports,
      "reason",
      "disabled",
      "reports",
      "Reports skipped because detection is disabled"
    );
    registerCounter(
      reg,
      appName,
      METRIC_HOT_ABORTED,
      abortedPromotions,
      null,
      null,
      "promotions",
      "Promotions whose HOT decision never reached delivery; seat returned"
    );
    registerCounter(
      reg,
      appName,
      METRIC_COOLING_RECHECK,
      rechecks,
      null,
      null,
      "checks",
      "LOW_QPS re-checks whose window remained at or above the cool band"
    );
    registerCounter(
      reg,
      appName,
      METRIC_COOLING_REASON,
      lowQpsCools,
      "reason",
      CoolReason.LOW_QPS.tag(),
      "cools",
      "Cool-downs triggered by low-QPS dwell"
    );
    registerCounter(
      reg,
      appName,
      METRIC_COOLING_REASON,
      expireCools,
      "reason",
      CoolReason.EXPIRE.tag(),
      "cools",
      "Cool-downs triggered by fixed expiration"
    );
    registerCounter(
      reg,
      appName,
      METRIC_WARMUP_PROMOTED,
      warmupPromoted,
      null,
      null,
      "promotions",
      "Keys promoted during post-warm-up activation"
    );
    registerCounter(
      reg,
      appName,
      METRIC_COOLING_REASON,
      replayExpireCools,
      "reason",
      CoolReason.REPLAY_EXPIRE.tag(),
      "cools",
      "Cool-downs triggered when a replay hold expired without graduating"
    );
    registerCounter(
      reg,
      appName,
      METRIC_SNAPSHOT_EXPORTS,
      snapshotExportsOk,
      "outcome",
      SnapshotExportOutcome.OK.tag(),
      "exports",
      "Snapshot exports written atomically"
    );
    registerCounter(
      reg,
      appName,
      METRIC_SNAPSHOT_EXPORTS,
      snapshotExportsEmpty,
      "outcome",
      SnapshotExportOutcome.EMPTY.tag(),
      "exports",
      "Snapshot exports skipped because no organic hot entries existed"
    );
    registerCounter(
      reg,
      appName,
      METRIC_SNAPSHOT_EXPORTS,
      snapshotExportsFailed,
      "outcome",
      SnapshotExportOutcome.FAILED.tag(),
      "exports",
      "Snapshot exports that failed"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_PROMOTED,
      replayPromoted,
      null,
      null,
      "promotions",
      "Keys promoted into replay hold"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_GRADUATED,
      replayGraduated,
      null,
      null,
      "graduations",
      "Replay-held keys that graduated to normal organic tracking"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_SKIPPED,
      replaySkippedAlreadyHot,
      "reason",
      ReplaySkipReason.ALREADY_HOT.tag(),
      "keys",
      "Replayed keys skipped because they were already hot"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_SKIPPED,
      replaySkippedUnowned,
      "reason",
      ReplaySkipReason.UNOWNED.tag(),
      "keys",
      "Replayed keys skipped because another Worker owns the shard"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_SKIPPED,
      replaySkippedFiltered,
      "reason",
      ReplaySkipReason.FILTERED.tag(),
      "keys",
      "Replayed keys skipped by the replay pattern filter"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_SKIPPED,
      replaySkippedUnsubscribed,
      "reason",
      ReplaySkipReason.UNSUBSCRIBED.tag(),
      "keys",
      "Replayed keys skipped because no connected App session subscribes to them"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_SKIPPED,
      replaySkippedCapacity,
      "reason",
      ReplaySkipReason.CAPACITY.tag(),
      "keys",
      "Replayed keys skipped because max-entries or HOT seat capacity was reached"
    );
    registerCounter(
      reg,
      appName,
      METRIC_REPLAY_SKIPPED,
      replaySkippedStale,
      "reason",
      ReplaySkipReason.STALE.tag(),
      "keys",
      "Replayed keys skipped because the snapshot exceeded max-age"
    );
    Gauge.builder(METRIC_SNAPSHOT_ENTRIES, this, metrics -> metrics.snapshotEntries)
      .tag("app", appName)
      .baseUnit("entries")
      .description("Organic entry count in the most recent successful snapshot export")
      .strongReference(true)
      .register(reg);

    this.reportEval = Timer.builder(METRIC_REPORT_EVAL)
      .tag("app", appName)
      .description("Per-report-batch evaluation latency excluding transport queue wait")
      .register(reg);
    this.coolingLateness = Timer.builder(METRIC_COOLING_LATENESS)
      .tag("app", appName)
      .description("How late a due cool-down check was processed")
      .register(reg);
  }

  /**
   * Binds gauges and source-backed cumulative counters once all detection components exist.
   */
  public synchronized void bindMeters(
    IntSupplier trackedKeys,
    LongSupplier staleEvictions,
    LongSupplier capacityEvictions,
    LongSupplier windowCapacityRejections,
    IntSupplier hotActive,
    IntSupplier hotCapacity,
    LongSupplier hotCapacityRejected,
    IntSupplier hotQueueDepth,
    IntSupplier coolQueueDepth,
    IntSupplier coolingScheduled
  ) {
    if (metersBound) {
      return;
    }
    metersBound = true;
    Gauge.builder(METRIC_WINDOW_TRACKED_KEYS, trackedKeys, IntSupplier::getAsInt)
      .tag("app", appName)
      .baseUnit("keys")
      .description("Keys holding a live sliding-window entry")
      .strongReference(true)
      .register(registry);
    FunctionCounter.builder(METRIC_WINDOW_EVICTIONS, this, ignored -> staleEvictions.getAsLong())
      .tag("app", appName)
      .tag("reason", "stale")
      .baseUnit("keys")
      .description("Sliding-window entries reclaimed by periodic stale/idle sweeps")
      .register(registry);
    FunctionCounter.builder(METRIC_WINDOW_EVICTIONS, this, ignored -> capacityEvictions.getAsLong())
      .tag("app", appName)
      .tag("reason", "capacity")
      .baseUnit("keys")
      .description("Idle sliding-window entries reclaimed to admit a new key at max-tracked-keys")
      .register(registry);
    FunctionCounter.builder(METRIC_WINDOW_CAPACITY_REJECTIONS, this, ignored -> windowCapacityRejections.getAsLong())
      .tag("app", appName)
      .baseUnit("admissions")
      .description("New-key admissions rejected because the tracked-key cap was reached")
      .register(registry);
    Gauge.builder(METRIC_HOT_ACTIVE, hotActive, IntSupplier::getAsInt)
      .tag("app", appName)
      .baseUnit("keys")
      .description("Keys currently holding a HOT seat")
      .strongReference(true)
      .register(registry);
    Gauge.builder(METRIC_HOT_CAPACITY, hotCapacity, IntSupplier::getAsInt)
      .tag("app", appName)
      .baseUnit("seats")
      .description("HOT seat capacity (zeta.worker.max-hot-keys)")
      .strongReference(true)
      .register(registry);
    FunctionCounter.builder(METRIC_HOT_CAPACITY_REJECTED, this, ignored -> hotCapacityRejected.getAsLong())
      .tag("app", appName)
      .baseUnit("promotions")
      .description("Promotions refused because every HOT seat was taken")
      .register(registry);
    Gauge.builder(METRIC_BROADCAST_QUEUE_DEPTH, hotQueueDepth, IntSupplier::getAsInt)
      .tag("app", appName)
      .tag("kind", "hot")
      .baseUnit("decisions")
      .description("Pending HOT decisions awaiting broadcast")
      .strongReference(true)
      .register(registry);
    Gauge.builder(METRIC_BROADCAST_QUEUE_DEPTH, coolQueueDepth, IntSupplier::getAsInt)
      .tag("app", appName)
      .tag("kind", "cool")
      .baseUnit("decisions")
      .description("Pending COOL decisions awaiting broadcast")
      .strongReference(true)
      .register(registry);
    Gauge.builder(METRIC_COOLING_SCHEDULED, coolingScheduled, IntSupplier::getAsInt)
      .tag("app", appName)
      .baseUnit("checks")
      .description("Cool-down checks currently linked in the timer wheels")
      .strongReference(true)
      .register(registry);
  }

  /** Registers the tenant-level active-window report total gauge. */
  public void bindTrafficWindow(LongSupplier windowTotal) {
    Gauge.builder(METRIC_REPORTS_WINDOW_TOTAL, windowTotal, LongSupplier::getAsLong)
      .tag("app", appName)
      .baseUnit("reports")
      .description("Total valid reported accesses for this tenant in the active sliding window")
      .strongReference(true)
      .register(registry);
  }

  /** Registers the Worker lifecycle state gauge ({@code 0=WARMING, 1=ACTIVE, 2=DRAINING}). */
  public void bindLifecycleState(Supplier<WorkerState> stateSupplier) {
    Gauge.builder(
      METRIC_LIFECYCLE_STATE,
      stateSupplier,
      supplier ->
        switch (supplier.get()) {
          case WARMING -> 0.0d;
          case ACTIVE -> 1.0d;
          case DRAINING -> 2.0d;
        }
    )
      .tag("app", appName)
      .description("Worker lifecycle state (0=WARMING, 1=ACTIVE, 2=DRAINING)")
      .strongReference(true)
      .register(registry);
  }

  /** Binds the replay queue and holding gauges once {@code HotspotReplayer} and {@code HotKeyRegistry} exist. */
  public synchronized void bindReplayMeters(IntSupplier replayQueued, IntSupplier replayHolding) {
    if (replayMetersBound) {
      return;
    }
    replayMetersBound = true;
    Gauge.builder(METRIC_REPLAY_QUEUED, replayQueued, IntSupplier::getAsInt)
      .tag("app", appName)
      .baseUnit("keys")
      .description("Keys remaining in the active paced hotspot replay")
      .strongReference(true)
      .register(registry);
    Gauge.builder(METRIC_REPLAY_HOLDING, replayHolding, IntSupplier::getAsInt)
      .tag("app", appName)
      .baseUnit("keys")
      .description("Live HOT seats still holding a predictive replay window")
      .strongReference(true)
      .register(registry);
  }

  /** Records keys promoted during the post-warm-up sweep. */
  public void countWarmupPromoted(long count) {
    if (count > 0L) {
      warmupPromoted.add(count);
    }
  }

  public void countSentDecision(DecisionKind kind) {
    sentDecisions.increment(kind);
  }

  public void countDroppedDecision(DecisionKind kind) {
    droppedDecisions.increment(kind);
  }

  public void countUndeliveredDecision(DecisionKind kind) {
    undeliveredDecisions.increment(kind);
  }

  public void countElidedDecision(DecisionKind kind) {
    elidedDecisions.increment(kind);
  }

  public void countSupersededDecision(DecisionKind kind) {
    supersededDecisions.increment(kind);
  }

  public void countExpiredDecision(DecisionKind kind) {
    expiredDecisions.increment(kind);
  }

  public void countAbortedPromotion() {
    abortedPromotions.increment();
  }

  public void countRecheck() {
    rechecks.increment();
  }

  public void countDisabledReport(long reports) {
    if (reports > 0) {
      disabledReports.add(reports);
    }
  }

  public void countEpochDroppedReport() {
    epochDroppedReports.increment();
  }

  public void countCoolReason(CoolReason reason) {
    switch (reason) {
      case LOW_QPS -> lowQpsCools.increment();
      case EXPIRE -> expireCools.increment();
      case REPLAY_EXPIRE -> replayExpireCools.increment();
    }
  }

  public void recordSnapshotExport(SnapshotExportOutcome outcome, int entries) {
    switch (outcome) {
      case OK -> {
        snapshotExportsOk.increment();
        snapshotEntries = entries;
      }
      case EMPTY -> snapshotExportsEmpty.increment();
      case FAILED -> snapshotExportsFailed.increment();
    }
  }

  public void countReplayPromoted() {
    replayPromoted.increment();
  }

  public void countReplayGraduated() {
    replayGraduated.increment();
  }

  public void countReplaySkipped(ReplaySkipReason reason, long count) {
    if (count <= 0L) {
      return;
    }
    switch (reason) {
      case ALREADY_HOT -> replaySkippedAlreadyHot.add(count);
      case UNOWNED -> replaySkippedUnowned.add(count);
      case FILTERED -> replaySkippedFiltered.add(count);
      case UNSUBSCRIBED -> replaySkippedUnsubscribed.add(count);
      case CAPACITY -> replaySkippedCapacity.add(count);
      case STALE -> replaySkippedStale.add(count);
    }
  }

  /** Registers the tenant-level shadow capacity rejection counter once. */
  public synchronized void bindShadowCapacityRejected(LongSupplier rejected) {
    if (shadowCapacityBound) {
      return;
    }
    shadowCapacityBound = true;
    FunctionCounter.builder(METRIC_SHADOW_CAPACITY_REJECTED, this, ignored -> rejected.getAsLong())
      .tag("app", appName)
      .baseUnit("promotions")
      .description("Shadow promotions refused because every shadow seat was taken")
      .register(registry);
  }

  public void ruleMatches(String ruleId, LongAdder total) {
    ruleCounter(METRIC_RULE_MATCHED, ruleId, total, "reports", "Reports that cleared the rule's promotion threshold");
  }

  public void rulePromotions(String ruleId, LongAdder total) {
    ruleCounter(METRIC_RULE_PROMOTED, ruleId, total, "promotions", "Promotions per rule");
  }

  public void ruleCools(String ruleId, LongAdder total) {
    ruleCounter(METRIC_RULE_COOLED, ruleId, total, "cools", "Cool-downs per rule");
  }

  public void ruleAborts(String ruleId, LongAdder total) {
    ruleCounter(METRIC_RULE_ABORTS, ruleId, total, "aborts", "Aborted promotions per rule");
  }

  /** Registers (or replaces) the shadow-active gauge for one shadow rule. */
  public synchronized void shadowActive(String ruleId, IntSupplier active) {
    Meter meter = Gauge.builder(METRIC_SHADOW_ACTIVE, active, IntSupplier::getAsInt)
      .tag("app", appName)
      .tag("rule", ruleId)
      .baseUnit("keys")
      .description("Keys currently marked shadow-hot by this shadow rule")
      .strongReference(true)
      .register(registry);
    shadowMeters.computeIfAbsent(ruleId, ignored -> new ArrayList<>(4)).add(meter.getId());
  }

  public void shadowMatches(String ruleId, LongAdder total) {
    shadowCounter(
      METRIC_SHADOW_MATCHED,
      ruleId,
      total,
      "reports",
      "Reports that cleared the shadow rule's promotion threshold"
    );
  }

  public void shadowPromotions(String ruleId, LongAdder total) {
    shadowCounter(METRIC_SHADOW_PROMOTED, ruleId, total, "promotions", "Shadow promotions per shadow rule");
  }

  public void shadowCools(String ruleId, LongAdder total) {
    shadowCounter(METRIC_SHADOW_COOLED, ruleId, total, "cools", "Shadow cool-downs per shadow rule");
  }

  /** Registers (or replaces) the sliding-window traffic total gauge for a share-gated shadow rule. */
  public synchronized void shadowWindowTotal(String ruleId, LongSupplier windowTotal) {
    Meter.Id previous = shadowWindowMeters.remove(ruleId);
    if (previous != null) {
      registry.remove(previous);
    }
    Meter meter = Gauge.builder(METRIC_SHADOW_WINDOW_TOTAL, windowTotal, LongSupplier::getAsLong)
      .tag("app", appName)
      .tag("rule", ruleId)
      .baseUnit("reports")
      .description("Total accesses matched by this share-gated shadow rule in the active sliding window")
      .strongReference(true)
      .register(registry);
    shadowWindowMeters.put(ruleId, meter.getId());
  }

  /** Removes only the shadow window-total gauge registered for {@code ruleId}. */
  public synchronized void unbindShadowRuleWindow(String ruleId) {
    Meter.Id id = shadowWindowMeters.remove(ruleId);
    if (id != null) {
      registry.remove(id);
    }
  }

  /** Registers (or replaces) the sliding-window traffic total gauge for a share-gated rule. */
  public synchronized void ruleWindowTotal(String ruleId, LongSupplier windowTotal) {
    Meter.Id previous = ruleWindowMeters.remove(ruleId);
    if (previous != null) {
      registry.remove(previous);
    }
    Meter meter = Gauge.builder(METRIC_RULE_WINDOW_TOTAL, windowTotal, LongSupplier::getAsLong)
      .tag("app", appName)
      .tag("rule", ruleId)
      .baseUnit("reports")
      .description("Total accesses matched by this share-gated rule in the active sliding window")
      .strongReference(true)
      .register(registry);
    ruleWindowMeters.put(ruleId, meter.getId());
  }

  /** Removes only the window-total gauge registered for {@code ruleId}. */
  public synchronized void unbindRuleWindow(String ruleId) {
    Meter.Id id = ruleWindowMeters.remove(ruleId);
    if (id != null) {
      registry.remove(id);
    }
  }

  public long startReportEval() {
    return System.nanoTime();
  }

  public void recordReportEval(long startNanos) {
    reportEval.record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
  }

  public void recordCoolingLateness(long latenessMs) {
    coolingLateness.record(latenessMs, TimeUnit.MILLISECONDS);
  }

  /**
   * Removes all per-rule meters (counters and window-total gauge) registered for {@code ruleId}.
   * No-op when none are tracked.
   *
   * @param ruleId retired active rule identifier
   */
  public synchronized void unbindRule(String ruleId) {
    removeMeters(ruleMeters, ruleWindowMeters, ruleId);
  }

  /**
   * Removes all per-rule shadow meters (active gauge, counters, and window-total gauge) registered
   * for {@code ruleId}. No-op when none are tracked.
   *
   * @param ruleId retired or promoted shadow rule identifier
   */
  public synchronized void unbindShadowRule(String ruleId) {
    removeMeters(shadowMeters, shadowWindowMeters, ruleId);
  }

  private void removeMeters(Map<String, List<Meter.Id>> seriesMap, Map<String, Meter.Id> windowMap, String ruleId) {
    List<Meter.Id> ids = seriesMap.remove(ruleId);
    if (ids != null) {
      for (Meter.Id id : ids) {
        registry.remove(id);
      }
    }
    Meter.Id windowId = windowMap.remove(ruleId);
    if (windowId != null) {
      registry.remove(windowId);
    }
  }

  private synchronized void ruleCounter(String name, String ruleId, LongAdder total, String unit, String description) {
    registerRuleCounter(ruleMeters, name, ruleId, total, unit, description);
  }

  private synchronized void shadowCounter(
    String name,
    String ruleId,
    LongAdder total,
    String unit,
    String description
  ) {
    registerRuleCounter(shadowMeters, name, ruleId, total, unit, description);
  }

  private void registerRuleCounter(
    Map<String, List<Meter.Id>> target,
    String name,
    String ruleId,
    LongAdder total,
    String unit,
    String description
  ) {
    Meter meter = FunctionCounter.builder(name, total, LongAdder::sum)
      .tag("app", appName)
      .tag("rule", ruleId)
      .baseUnit(unit)
      .description(description)
      .register(registry);
    target.computeIfAbsent(ruleId, ignored -> new ArrayList<>(4)).add(meter.getId());
  }

  private static void registerCounter(
    MeterRegistry registry,
    String appName,
    String name,
    LongAdder total,
    @Nullable String tagKey,
    @Nullable String tagValue,
    String unit,
    String description
  ) {
    FunctionCounter.Builder<LongAdder> builder = FunctionCounter.builder(name, total, LongAdder::sum)
      .tag("app", appName)
      .baseUnit(unit)
      .description(description);
    if (tagKey != null && tagValue != null) {
      builder.tag(tagKey, tagValue);
    }
    builder.register(registry);
  }

  private static DecisionCounters decisionCounters(
    MeterRegistry registry,
    String appName,
    String outcome,
    String description
  ) {
    LongAdder hot = new LongAdder();
    LongAdder cool = new LongAdder();
    FunctionCounter.builder(METRIC_DECISIONS, hot, LongAdder::sum)
      .tag("app", appName)
      .tag("kind", "hot")
      .tag("outcome", outcome)
      .baseUnit("decisions")
      .description(description)
      .register(registry);
    FunctionCounter.builder(METRIC_DECISIONS, cool, LongAdder::sum)
      .tag("app", appName)
      .tag("kind", "cool")
      .tag("outcome", outcome)
      .baseUnit("decisions")
      .description(description)
      .register(registry);
    return new DecisionCounters(hot, cool);
  }

  private record DecisionCounters(LongAdder hot, LongAdder cool) {
    private void increment(DecisionKind kind) {
      switch (kind) {
        case HOT -> hot.increment();
        case COOL -> cool.increment();
      }
    }
  }
}
