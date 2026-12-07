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

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Publishes HOT and COOL decisions to all application instances as encoded frames.
 *
 * <p>Each message carries a monotonically increasing <b>decision version</b> allocated upstream under
 * the per-key lock that performed the transition (see {@link #send}), so version order is causal, not
 * the order threads reached the wire. The frame is stamped with this process's node id and epoch and
 * addressed to one application; the receiver still checks the tenant the frame declares.
 *
 * <p><b>The accepted record is wire truth, not a guess about the cluster.</b> It stores the last
 * decision that at least one session accepted, plus the version watermark advanced by an elided
 * decision. A frame the transport accepted for no session did not change the cluster's state and
 * does not become wire truth. Only an
 * equal/lower version and the 100 ms same-type debounce suppress a decision; a COOL is never
 * suppressed because the last wire state is COOL, since an App may have promoted locally after it. A
 * send failure keeps the last confirmed version and wire type but clears the confirmation and
 * debounce anchor. A record whose last wire state is COOL is retained for twice
 * {@code broadcast.max-decision-age-ms}; a HOT record is retained for as long as it remains the
 * last confirmed wire state, with a size cap as the backstop for a COOL that never reached the
 * funnel (queue saturation).
 *
 * <p>Only the dispatcher's drain thread calls the package-private classification and send methods,
 * so every accepted-record mutation is single-threaded; {@link AcceptedDecision} values are
 * immutable and the ledger is two insertion-ordered tiers, not a concurrent cache. A decision lost
 * while an App was offline is recovered by the connect-time HOT snapshot; a COOL the App missed is
 * corrected by that snapshot's difference check, because a HeatLease has no finite TTL.
 *
 * <p>design decisions: decision delivery
 */
@Slf4j
public class WorkerBroadcaster {

  /**
   * What happened to one decision at the funnel. The dispatcher spends a token for every attempt it
   * handed to the transport — {@link #SENT} and {@link #UNDELIVERED} alike, because both encoded the
   * frame and walked the session fan-out; an in-memory suppression costs no network budget,
   * {@link #FAILED} has already been counted as a dropped decision here, and every outcome is counted
   * in this funnel, {@link #EXPIRED} included.
   */
  enum Delivery {
    /**
     * Handed to the transport and accepted by at least one session. The stream transport has no
     * publisher confirm, so this is not a peer acknowledgement.
     */
    SENT,
    /**
     * Handed to the transport, but no session accepted it: no App is connected, or every session
     * queue was full. The cluster's state did not change; the dispatcher returns a HOT's seat.
     */
    UNDELIVERED,
    /**
     * Suppressed in memory without changing the wire state: the exact version was already the
     * watermark, or the same type was sent inside the debounce window. The caller must not return a
     * HOT seat for this outcome.
     */
    ELIDED,
    /**
     * Dropped because a <em>newer</em> version for the key was already accepted; the rollback is
     * identity-guarded and cannot undo that newer transition.
     */
    SUPERSEDED,
    /**
     * The queue-residency bound passed after the state machine proved a send was required. The
     * decision never touched the wire; the dispatcher counts it as expired and returns a HOT's
     * seat.
     */
    EXPIRED,
    /** The publish threw; the drop is counted. */
    FAILED,
  }

  /** Length of the same-type debounce window, anchored at the last <em>sent</em> decision. */
  private static final long DEDUP_WINDOW_MS = 100L;

  /**
   * Per-key wire state and ordering watermark. Every field is immutable so a record read from the
   * ledger is a stable fact. {@code flags} packs the last <em>confirmed</em> wire type, whether a
   * send completed, and whether the record still needs the long HOT retention; {@code sentAtMs} is
   * the monotonic instant of that send, used only for the 100 ms debounce, and {@code updatedAtMs}
   * is the monotonic instant of this record's last write, which anchors the COOL retention on the
   * same clock as the debounce, the queue age bound and every other deadline in the Worker. Both
   * instants are full {@code long}s; a narrowed field aliases intervals across its wrap, and a HOT
   * record can outlive any such wrap by years.
   */
  private record AcceptedDecision(long sentAtMs, long updatedAtMs, long version, int flags) {
    private static final int HOT_BIT = 1;
    private static final int CONFIRMED_BIT = 1 << 1;
    private static final int HOT_RETENTION_BIT = 1 << 2;

    /**
     * Records a decision that reached the transport.
     *
     * @param version   the causal decision version
     * @param hot       whether the decision was HOT
     * @param sentAtMs  the monotonic send instant
     * @return the confirmed record
     */
    static AcceptedDecision confirmed(long version, boolean hot, long sentAtMs) {
      int flags = CONFIRMED_BIT | (hot ? HOT_BIT | HOT_RETENTION_BIT : 0);
      return new AcceptedDecision(sentAtMs, sentAtMs, version, flags);
    }

    /**
     * Advances the version watermark without asserting a new wire state. Called for an elided
     * decision, which never touched the wire.
     *
     * <p>A debounced HOT is a real re-promotion that only the 100 ms window kept off the wire: the
     * Worker holds an active HOT seat again, so the long retention has to come back even when an
     * expired COOL cleared it a moment earlier. A same-version replay must not resurrect it — that
     * decides nothing new about the key.
     *
     * @param version   the new watermark
     * @param retainHot whether this elision re-establishes the long HOT retention
     * @param nowMs     the monotonic instant of this write
     * @return a copy with the wire state and debounce anchor unchanged
     */
    AcceptedDecision advance(long version, boolean retainHot, long nowMs) {
      return new AcceptedDecision(sentAtMs, nowMs, version, retainHot ? flags | HOT_RETENTION_BIT : flags);
    }

    /**
     * Clears the confirmation and debounce anchor while keeping the last confirmed version and wire
     * type. Called when a publish throws: the transport may or may not have received the failed
     * decision, so it cannot become wire truth, but the version it was ordered against must stay
     * suppressed. The long HOT retention is cleared too: the failed transition may be the one whose
     * seat the dispatcher returns, so the record only needs the queue-residency bound to keep its
     * version watermark.
     *
     * @param nowMs the monotonic instant of this write
     * @return a copy that only carries the last confirmed watermark and wire type
     */
    AcceptedDecision unconfirmed(long nowMs) {
      return new AcceptedDecision(0L, nowMs, version, flags & HOT_BIT);
    }

    /**
     * Gives up the long HOT retention while keeping the wire state and debounce anchor. Called when
     * a COOL expired before it could be sent: the cluster may still be hot, but this Worker is not,
     * so the record only needs the queue-residency bound.
     *
     * @param nowMs the monotonic instant of this write
     * @return a copy whose retention is the COOL bound
     */
    AcceptedDecision retentionLimited(long nowMs) {
      return new AcceptedDecision(sentAtMs, nowMs, version, flags & ~HOT_RETENTION_BIT);
    }

    /**
     * @return whether the last confirmed wire state was HOT
     */
    boolean hot() {
      return (flags & HOT_BIT) != 0;
    }

    /**
     * @return whether this record still requires the long HOT retention
     */
    boolean hotRetained() {
      return (flags & HOT_RETENTION_BIT) != 0;
    }

    /**
     * Whether this record has the same wire state and a real send inside the debounce window.
     *
     * @param hot   the decision type being considered
     * @param nowMs the monotonic sample of that decision
     * @return {@code true} when the decision is a duplicate of the last real send
     */
    boolean debounced(boolean hot, long nowMs) {
      if ((flags & CONFIRMED_BIT) == 0 || hot() != hot) {
        return false;
      }
      long elapsed = nowMs - sentAtMs;
      return elapsed >= 0L && elapsed < DEDUP_WINDOW_MS;
    }
  }

  /**
   * The accepted ledger: two insertion-ordered tiers, the COOL expiry and the capacity cap applied
   * from the head.
   *
   * <p>Every access comes from the dispatcher's drain thread, so the ledger needs no lock, cursor or
   * expiry wheel of its own. The {@code cool} tier holds records whose retention is the queue bound
   * — a COOL wire state, an unconfirmed record, or one that gave the long retention up — ordered by
   * {@code updatedAtMs} ascending: the drain thread's clock samples are non-decreasing and every
   * write re-inserts at the tail, so expiry is a head walk that stops at the first live record. A
   * cached lower bound on the head's write instant skips that walk until expiry is possible. The
   * {@code hot} tier holds the records that still need the long retention and has no time bound; only
   * the cap consumes it, and only once the {@code cool} tier is empty, so a burst of short-lived keys
   * can never displace the evidence that the cluster was told a long-lived key is hot.
   */
  private static final class AcceptedStore {

    private final LinkedHashMap<String, AcceptedDecision> cool = new LinkedHashMap<>();
    private final LinkedHashMap<String, AcceptedDecision> hot = new LinkedHashMap<>();
    private final long retentionMs;
    private final long maxEntries;

    /**
     * Lower bound on the oldest entry's {@code updatedAtMs} in {@link #cool}, meaningful only while
     * the tier is non-empty. Removing or moving the head can leave it older than the new head, which
     * costs one extra head walk and never hides an expired record.
     */
    private long oldestCoolAtMs;

    private AcceptedStore(long maxEntries, long retentionMs) {
      this.maxEntries = maxEntries;
      this.retentionMs = retentionMs;
    }

    /**
     * Reads one key's record, expiring the {@code cool} tier first so a record past its retention is
     * never returned.
     *
     * @param key   the decision's cache key
     * @param nowMs the monotonic sample of this read
     * @return the record, or {@code null} when the key has no live record
     */
    @Nullable
    private AcceptedDecision get(String key, long nowMs) {
      expireCool(nowMs);
      AcceptedDecision record = hot.get(key);
      return record != null ? record : cool.get(key);
    }

    /**
     * Replaces the key's record, moving it to the tier its retention requires.
     *
     * <p>The previous record is removed before the cap is applied, so an in-place update never costs
     * another key its record; the cap is applied before the insert, so the record being written can
     * never be the one it evicts.
     *
     * @param key    the decision's cache key
     * @param record the new record
     * @param nowMs  the monotonic sample of this write
     */
    private void put(String key, AcceptedDecision record, long nowMs) {
      // A key lives in exactly one tier, so the cool probe runs only when the hot tier missed.
      if (hot.remove(key) == null) {
        cool.remove(key);
      }
      expireCool(nowMs);
      while (size() >= maxEntries) {
        if (!dropOldest(cool) && !dropOldest(hot)) {
          break;
        }
      }
      if (record.hotRetained()) {
        hot.put(key, record);
      } else {
        if (cool.isEmpty()) {
          oldestCoolAtMs = record.updatedAtMs();
        }
        cool.put(key, record);
      }
    }

    private int size() {
      return hot.size() + cool.size();
    }

    /**
     * Drops every {@code cool} record whose retention ran out, in insertion order.
     *
     * <p>The cached lower bound lets a fresh head skip the iterator allocation entirely; a walk that
     * stops at a live record refreshes the bound to that record's exact write instant.
     *
     * @param nowMs the monotonic sample of this access
     */
    private void expireCool(long nowMs) {
      if (cool.isEmpty() || nowMs - oldestCoolAtMs < retentionMs) {
        return;
      }
      Iterator<Map.Entry<String, AcceptedDecision>> head = cool.entrySet().iterator();
      while (head.hasNext()) {
        Map.Entry<String, AcceptedDecision> oldest = head.next();
        long updatedAtMs = oldest.getValue().updatedAtMs();
        if (nowMs - updatedAtMs < retentionMs) {
          oldestCoolAtMs = updatedAtMs;
          return;
        }
        head.remove();
      }
    }

    /**
     * Removes the tier's oldest entry.
     *
     * @param tier the tier to drop from
     * @return {@code false} when the tier is empty
     */
    private static boolean dropOldest(LinkedHashMap<String, AcceptedDecision> tier) {
      Iterator<Map.Entry<String, AcceptedDecision>> oldest = tier.entrySet().iterator();
      if (!oldest.hasNext()) {
        return false;
      }
      oldest.next();
      oldest.remove();
      return true;
    }
  }

  /**
   * Per-key wire state in two insertion-ordered tiers. A record whose last wire state is HOT lives in
   * the {@code hot} tier and never expires on time — the Worker can hold that seat indefinitely under
   * {@code COOL_FOR_LOW_QPS} — while a COOL-state, unconfirmed or retention-limited record lives in
   * the {@code cool} tier and expires after twice the maximum queue residency, once every decision
   * that could still be compared against it has already been dropped as expired. The cap is the
   * backstop for a COOL dropped before the funnel (queue saturation), which no record update sees.
   */
  private final AcceptedStore accepted;

  /**
   * Detection-plane meters (documented in docs/MONITOR.md). A meter-less instance is a no-op, so
   * the send funnel never branches on whether metrics are wired.
   */
  private final WorkerDetectionMetrics metrics;

  /**
   * The frame channel owned by the transport; its return value is how many sessions accepted the
   * frame.
   */
  private final FrameSender sender;

  /** This process's node id and epoch, stamped on every decision. */
  private final WorkerIdentity identity;

  /** This application's tenant key, stamped so another App on the transport can drop the frame. */
  private final String appName;

  /**
   * Constructs a broadcaster that sends each decision once.
   *
   * @param sender            hands one encoded frame to the transport and returns the number of
   *                          sessions that accepted it
   * @param identity          this process's node id and epoch
   * @param appName           the tenant the frame is addressed to; never blank
   * @param metrics           the emission counters (a meter-less instance is a no-op)
   * @param maxDecisionAgeMs  the queue-residency bound whose double sizes the COOL retention
   * @param maxAcceptedEntries the hard cap on retained per-key records
   */
  public WorkerBroadcaster(
    FrameSender sender,
    WorkerIdentity identity,
    String appName,
    WorkerDetectionMetrics metrics,
    long maxDecisionAgeMs,
    long maxAcceptedEntries
  ) {
    this.sender = sender;
    this.identity = identity;
    this.appName = appName;
    this.metrics = metrics;
    long retentionMs = maxDecisionAgeMs > Long.MAX_VALUE / 2L ? Long.MAX_VALUE : 2L * maxDecisionAgeMs;
    this.accepted = new AcceptedStore(maxAcceptedEntries, retentionMs);
  }

  /**
   * The highest decision version the funnel has accepted for the key, or {@code 0} when the key
   * has no live record.
   *
   * <p>Used by a pre-funnel rollback that has no funnel outcome of its own (the shutdown drain and
   * an unexpected round failure), where it decides whether a HOT seat is safe to return.
   *
   * @param cacheKey the key the decision is about
   * @return the accepted version, or {@code 0} when the key has no live record
   */
  long acceptedVersion(String cacheKey) {
    AcceptedDecision prev = accepted.get(cacheKey, TimeSource.monotonicMillis());
    return prev == null ? 0L : prev.version();
  }

  /**
   * The version a connect-time snapshot may publish for one HOT entry, or {@code 0} when this entry's
   * decision never reached the wire.
   *
   * <p>A snapshot grants a lease with no expiry, so it may only describe state the funnel already
   * accepted. An entry whose HOT is still queued — or was refused at a full lane and rolled back —
   * is not cluster state yet; publishing it here would grant a lease the Worker is about to abort,
   * and the abort sends no COOL because no App ever held the key. An accepted HOT at or above the
   * entry's version is wire truth and is published at the entry's own version. A re-promotion inside
   * the debounce window is folded into the last real send by the funnel, so the snapshot publishes
   * that accepted version: the elided decision leaves the wire state unchanged, which makes the two
   * statements identical.
   *
   * <p>Only the dispatcher's drain thread calls this — the same thread that sends the decisions — so
   * the read reuses the ledger without a lock (the snapshot is sampled between two rounds, never
   * beside a send).
   *
   * @param cacheKey     the entry's cache key
   * @param entryVersion the version the registry allocated for the entry
   * @param nowMs        the monotonic sample of the snapshot walk
   * @return the version to publish, or {@code 0} when the entry has no accepted HOT
   */
  long publishedHotVersion(String cacheKey, long entryVersion, long nowMs) {
    AcceptedDecision prev = accepted.get(cacheKey, nowMs);
    if (prev == null || !prev.hot()) {
      return 0L;
    }
    if (prev.version() >= entryVersion) {
      return entryVersion;
    }
    return prev.debounced(true, nowMs) ? prev.version() : 0L;
  }

  /**
   * Broadcasts one decision, honouring its causal version, in <b>one</b> wire-state lookup.
   *
   * <p>A decision at or below the last accepted version is suppressed in memory:
   * {@link Delivery#ELIDED} for an equal version, {@link Delivery#SUPERSEDED} for a lower one, never
   * a send failure. An empty record is not proof that the cluster is cold, so a COOL with no record
   * is sent. The age bound is applied by {@link #decide} only after the state machine proves a send
   * is required, so a decision that cannot change the cluster's state is never reported expired.
   *
   * <p>The caller guarantees a positive causal version allocated at the upstream transition
   * (design decisions: decision delivery).
   *
   * @param key         the decision's cache key
   * @param kind        the decision kind
   * @param version     the causal version allocated at the upstream transition
   * @param expiresAtMs the first monotonic instant at which queue residency has expired, or a value
   *                    no sample reaches for an unbounded caller
   * @return the outcome of the funnel
   */
  Delivery send(String key, DecisionKind kind, long version, long expiresAtMs) {
    long sentAtMs = TimeSource.monotonicMillis();
    AcceptedDecision prev = accepted.get(key, sentAtMs);
    Delivery terminal = decide(sentAtMs, kind, version, expiresAtMs, prev);
    return terminal != null
      ? settle(terminal, prev, key, kind, version, sentAtMs)
      : emit(key, kind, version, sentAtMs, prev);
  }

  /**
   * Sends one decision and records its outcome. A send at least one session accepted makes the
   * accepted record the new wire state; a send no session accepted, and a publish that throws,
   * settle through {@link #keepWatermarkOnly} and are counted as undelivered or dropped.
   *
   * <p>Once the publish returns, the record update and the outcome meter are in-memory bookkeeping
   * and are not guarded: they cannot fail for a valid key/value, and a guard could only turn a
   * diagnostics error into a delivery failure.
   *
   * @param key      the decision's cache key
   * @param kind     the decision kind
   * @param version  the causal decision version
   * @param sentAtMs the monotonic send instant
   * @param prev     the accepted record {@link #send} classified against, or {@code null}
   * @return {@link Delivery#SENT}, {@link Delivery#UNDELIVERED} or {@link Delivery#FAILED}
   */
  private Delivery emit(String key, DecisionKind kind, long version, long sentAtMs, @Nullable AcceptedDecision prev) {
    int receivers;
    try {
      receivers = sender.send(
        WireCodec.encodeDecision(
          key,
          kind,
          version,
          identity.epoch(),
          TimeSource.currentTimeMillis(),
          identity.nodeId(),
          appName
        )
      );
    } catch (RuntimeException e) {
      keepWatermarkOnly(key, prev, sentAtMs);
      metrics.countDroppedDecision(kind);
      if (log.isDebugEnabled()) {
        log.debug("Failed to broadcast {} decision for key={}: {}", kind, key, e.toString());
      }
      return Delivery.FAILED;
    }

    if (receivers == 0) {
      // The frame left the Worker but no App accepted it, so the cluster's wire state did not change.
      keepWatermarkOnly(key, prev, sentAtMs);
      metrics.countUndeliveredDecision(kind);
      return Delivery.UNDELIVERED;
    }

    accepted.put(key, AcceptedDecision.confirmed(version, kind == DecisionKind.HOT, sentAtMs), sentAtMs);
    metrics.countSentDecision(kind);
    return Delivery.SENT;
  }

  /**
   * The record rule a frame that changed no App's state follows, whether the publish threw or no
   * session accepted the frame: the last confirmed version and wire type stay as the ordering
   * watermark, and the confirmation and debounce anchor are cleared (see
   * {@link AcceptedDecision#unconfirmed}).
   *
   * @param key    the decision's cache key
   * @param prev   the accepted record the send was classified against, or {@code null}
   * @param nowMs  the monotonic send instant
   */
  private void keepWatermarkOnly(String key, @Nullable AcceptedDecision prev, long nowMs) {
    if (prev != null) {
      accepted.put(key, prev.unconfirmed(nowMs), nowMs);
    }
  }

  /**
   * Settles a terminal in-memory outcome for a token-starved head after the dispatcher claims it.
   * One ledger read and one clock sample decide, claim and settle, so a shutdown withdrawal cannot
   * leave the funnel claiming a decision the submitter already discarded.
   *
   * @param key         the decision's cache key
   * @param kind        the decision kind
   * @param version     the causal decision version
   * @param expiresAtMs the first monotonic instant at which queue residency has expired
   * @param claim       takes ownership of the head; a losing claim returns no outcome
   * @return the outcome, or {@code null} when the head is sendable or its claim lost a shutdown race
   */
  @Nullable
  Delivery settleIfTerminal(String key, DecisionKind kind, long version, long expiresAtMs, BooleanSupplier claim) {
    long nowMs = TimeSource.monotonicMillis();
    AcceptedDecision prev = accepted.get(key, nowMs);
    Delivery outcome = decide(nowMs, kind, version, expiresAtMs, prev);
    if (outcome == null || !claim.getAsBoolean()) {
      return null;
    }
    settle(outcome, prev, key, kind, version, nowMs);
    return outcome;
  }

  /**
   * Applies one terminal in-memory outcome: advances the version watermark for an elision, keeps the
   * wire state unchanged, and charges the outcome's meter. The send path and the token-starved head
   * share this tail, so both treat the same classification identically.
   */
  private Delivery settle(
    Delivery outcome,
    @Nullable AcceptedDecision prev,
    String key,
    DecisionKind kind,
    long version,
    long nowMs
  ) {
    switch (outcome) {
      case EXPIRED -> {
        // A COOL that expired before it could be sent is the last evidence the Worker held the
        // key hot. Drop the long retention so a one-off key cannot pin its record forever;
        // the wire state and watermark stay untouched because the cluster may still be hot.
        if (prev != null && prev.hotRetained() && kind == DecisionKind.COOL) {
          accepted.put(key, prev.retentionLimited(nowMs), nowMs);
        }
        metrics.countExpiredDecision(kind);
        if (log.isDebugEnabled()) {
          log.debug("Expired {} decision for key={} before it reached the wire", kind, key);
        }
      }
      // An elision is only ever classified against a live record, so the predecessor is present.
      case ELIDED -> {
        AcceptedDecision live = Objects.requireNonNull(prev, "ELIDED is only classified against a live record");
        boolean retainHot = kind == DecisionKind.HOT && version > live.version();
        accepted.put(key, live.advance(version, retainHot, nowMs), nowMs);
        metrics.countElidedDecision(kind);
      }
      case SUPERSEDED -> metrics.countSupersededDecision(kind);
      // SENT, UNDELIVERED and FAILED are settled by the send path, never classified in memory.
      case SENT, UNDELIVERED, FAILED -> {
      }
    }
    return outcome;
  }

  /**
   * The single in-memory state machine shared by the send path and the token-starved head. It decides
   * before the age bound: a decision whose age cannot change the cluster's state is elided or dropped
   * as superseded, never misreported as expired.
   */
  @Nullable
  private static Delivery decide(
    long nowMs,
    DecisionKind kind,
    long version,
    long expiresAtMs,
    @Nullable AcceptedDecision prev
  ) {
    if (prev == null) {
      return nowMs >= expiresAtMs ? Delivery.EXPIRED : null;
    }

    long prevVersion = prev.version();
    if (prevVersion >= version) {
      // The exact version is already the state this Worker holds, whatever its type. A replay is
      // not an undelivered transition; a strictly newer decision was accepted while this one waited,
      // and the transition that produced it owns the key's seat.
      return prevVersion == version ? Delivery.ELIDED : Delivery.SUPERSEDED;
    }

    if (prev.debounced(kind == DecisionKind.HOT, nowMs)) {
      return Delivery.ELIDED;
    }
    return nowMs >= expiresAtMs ? Delivery.EXPIRED : null;
  }
}
