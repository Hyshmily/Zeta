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
package io.github.hyshmily.zeta.worker.detection.window;

import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * The admission bound for the detector's window map: a soft cap on the map's own size, one locked
 * sampling pass, and a short saturation window.
 *
 * <p>
 * The cap is read from the map ({@link ConcurrentHashMap#mappingCount()}) on every creation, so no
 * second counter has to be kept in step with the table. A new key below the cap is admitted
 * immediately. At the cap one admission takes the sampler lock with {@code tryLock}, walks up to
 * {@code sampleSize} entries and applies the caller's evictor inside that section; the evictor
 * removes the candidate only when this pass tombstoned it. A pass that reclaims nothing opens the
 * saturation window and refuses its own admission, and an admission that loses the lock to a
 * running pass is refused too so concurrent arrivals cannot grow the table past the cap during a
 * flood. The refused key's next report retries once the pass has finished, and the room it makes is
 * observed by subsequent admissions.
 *
 * <p>
 * The walk is a Clock-style sweep hand that resumes where the previous pass stopped. A
 * {@link ConcurrentHashMap} iterator pins the table it was created over, so the periodic sweep
 * drops the hand through {@link #releaseHand()} without taking the sampler lock.
 *
 * <p>
 * design decisions: worker pipeline
 *
 * @param <V> the map's value type
 */
@Internal
@Slf4j
public final class SamplingReclaimer<V> {

  /**
   * How long a completed pass that found no reclaimable entry keeps the table saturated. While open,
   * new-key admissions at the cap are refused without running another walk.
   */
  private static final long SATURATION_COOLDOWN_MS = 50L;

  private final ConcurrentHashMap<String, V> map;

  /** Human-readable component name used in the rejection log line. */
  private final String componentName;

  /** Set when an admission at the cap found nothing idle to reclaim. */
  private final AtomicBoolean reliefRequested = new AtomicBoolean();

  /**
   * Monotonic millisecond deadline until which a completed "nothing idle" pass suppresses admissions at the cap;
   * {@link Long#MIN_VALUE} when the last pass reclaimed an entry or no pass has run.
   */
  private final AtomicLong saturatedUntilMs = new AtomicLong(Long.MIN_VALUE);

  /** Cumulative idle entries reclaimed to admit a new key at the cap. */
  private final LongAdder capacityEvictions = new LongAdder();

  /**
   * Cumulative new-key admissions rejected by the cap. A key flood rejects from every report thread at once, while
   * readers are only the monitor scrape and the endpoint; {@link LongAdder} spreads those writes across cells instead
   * of bouncing one cache line.
   */
  private final LongAdder rejectedNewKeys = new LongAdder();

  private final ReentrantLock lock = new ReentrantLock();

  /**
   * Soft admission cap; {@code <= 0} disables the bound. Fixed after construction.
   */
  private final long maxTrackedKeys;

  private final int sampleSize;

  /**
   * The live hand; {@code null} before the first sampling pass, after the tail, or after
   * {@link #releaseHand()}. The sampler keeps the iterator in a local while it walks, and only it
   * calls {@link Iterator#next()}; the sweep clears this reference from any thread, so the write is
   * volatile and never touches the iterator itself.
   */
  private volatile @Nullable Iterator<Map.Entry<String, V>> cursor;

  /**
   * The component-specific idle test the sampling pass applies. It receives the pass's clock
   * sample as a primitive so a caller can pass a stateless method reference instead of a
   * capturing lambda, and returns {@code true} only when this call tombstoned the entry and
   * removed it.
   *
   * @param <V> the map's value type
   */
  @FunctionalInterface
  public interface IdleEvictor<V> {
    /**
     * @param entry    the sampled entry
     * @param nowSlice the pass's absolute time slice
     * @return {@code true} only when this call tombstoned and removed the entry
     */
    boolean evictIfIdle(Map.Entry<String, V> entry, long nowSlice);
  }

  /** @return cumulative new-key admissions rejected by the cap */
  public long rejectedNewKeys() {
    return rejectedNewKeys.sum();
  }

  /** @return cumulative idle entries reclaimed to admit a new key at the cap */
  public long capacityEvictions() {
    return capacityEvictions.sum();
  }

  /**
   * Creates a reclaimer over the given map.
   *
   * @param componentName  human-readable component name used in the rejection DEBUG log
   * @param map            the map to sample
   * @param sampleSize     the maximum number of entries visited per pass
   * @param maxTrackedKeys the admission cap; {@code <= 0} disables it
   */
  public SamplingReclaimer(
    String componentName,
    ConcurrentHashMap<String, V> map,
    int sampleSize,
    long maxTrackedKeys
  ) {
    this.map = map;
    // The first pass creates the hand over the table as it is then, not over the empty table this constructor sees;
    // an iterator created here is exhausted before the first admission.
    this.cursor = null;
    this.sampleSize = sampleSize;
    this.componentName = componentName;
    this.maxTrackedKeys = maxTrackedKeys;
  }

  /**
   * Consumes the "an admission at the cap found nothing idle" signal. The periodic scan uses it to run once with the
   * accelerated threshold.
   *
   * @return {@code true} if relief was requested since the previous call
   */
  public boolean consumeReliefRequest() {
    // The periodic sweep calls this once per interval whether or not a rejection happened. Reading first keeps the
    // common empty case from issuing an atomic write; a rejection that lands between the read and the getAndSet is
    // already covered by the sweep currently running with the relief threshold, and the next rejection re-arms it for
    // the following sweep.
    return reliefRequested.getOpaque() && reliefRequested.getAndSet(false);
  }

  /**
   * Decides whether a new key may enter at the cap.
   *
   * <p>
   * Below the cap the map's own size is the whole check. At the cap one admission runs the sampling
   * pass; every other admission is refused: an arrival during an open saturation window, an arrival
   * that loses the sampler lock because a pass is running, and the pass's own admission when nothing
   * idle is reclaimed while the table remains at the cap. Refusing them keeps the table bounded
   * under concurrent floods; a refusal is temporary (the key's next report retries), and a pass that
   * reclaims entries frees room for subsequent admissions.
   *
   * <p>The evictor runs under the sampler lock and must not acquire a lock that can reach back into
   * this reclaimer.
   *
   * @param key      the key being admitted; used only for the DEBUG line
   * @param nowSlice the pass's clock sample, passed through to {@code evict}
   * @param evict    removes the candidate when it is still idle under its own guard; returns
   *                 {@code true} only when this call tombstoned and removed the entry
   * @return {@code true} when the caller may create its entry
   */
  public boolean tryAdmit(String key, long nowSlice, IdleEvictor<V> evict) {
    long cap = maxTrackedKeys;
    if (cap <= 0L || map.mappingCount() < cap) {
      return true;
    }
    if (isSaturated()) {
      return reject(key);
    }
    if (!lock.tryLock()) {
      // A pass is running and the table is at the cap: admitting here would add the entry the pass
      // is scanning for. This key retries on its next report.
      return reject(key);
    }
    try {
      // A pass that reached the lock after another admission opened the saturation window skips the
      // walk: the window is the newest evidence.
      if (isSaturated()) {
        return reject(key);
      }
      int reclaimed = sample(nowSlice, evict);
      if (reclaimed > 0) {
        // Both writes are usually no-ops: the saturation window is normally closed, and the table is
        // only still at the cap during a flood.
        if (saturatedUntilMs.getOpaque() != Long.MIN_VALUE) {
          saturatedUntilMs.set(Long.MIN_VALUE);
        }
        if (map.mappingCount() >= cap) {
          requestRelief();
        }
        return true;
      }
      if (map.mappingCount() >= cap) {
        saturatedUntilMs.set(TimeSource.monotonicMillis() + SATURATION_COOLDOWN_MS);
        requestRelief();
        // Nothing idle to reclaim: this admission is the saturation, not an exception to it.
        return reject(key);
      }
      // The pass reclaimed nothing because the periodic sweep had already drained the table; the
      // caller fits under the cap now.
      return true;
    } finally {
      lock.unlock();
    }
  }

  /**
   * One locked sampling pass: walk at most {@code sampleSize} entries and apply the caller's
   * evictor to each.
   *
   * <p>The saturation verdict is taken by the caller after this walk, against the map's size as it
   * is then: the periodic sweep does not take the sample lock, so it can release entries during the
   * walk, and a pass over the survivors must not report a saturation that no longer holds.
   *
   * @param nowSlice the pass's clock sample, passed through to the evictor
   * @param evict    removes the candidate when it is still idle under its own guard
   * @return the number of entries this pass reclaimed
   */
  private int sample(long nowSlice, IdleEvictor<V> evict) {
    int steps = Math.min(sampleSize, map.size());
    Iterator<Map.Entry<String, V>> it = cursor;
    int reclaimed = 0;
    for (int i = 0; i < steps; i++) {
      if (it == null || !it.hasNext()) {
        it = map.entrySet().iterator();
        if (!it.hasNext()) {
          cursor = null;
          break;
        }
        cursor = it;
      }
      if (evict.evictIfIdle(it.next(), nowSlice)) {
        reclaimed++;
      }
    }
    if (reclaimed > 0) {
      capacityEvictions.add(reclaimed);
    }
    return reclaimed;
  }

  /**
   * Whether a completed pass recently found nothing idle. While {@code true}, an admission at the
   * cap rejects without taking the sampler lock: repeating the walk would only burn a scan to learn
   * the same answer.
   *
   * @return {@code true} while the saturation window is open
   */
  private boolean isSaturated() {
    long until = saturatedUntilMs.get();
    return until != Long.MIN_VALUE && TimeSource.monotonicMillis() < until;
  }

  /**
   * Arms the periodic relief scan; the read-before-write avoids a needless cache-line bounce.
   */
  private void requestRelief() {
    if (!reliefRequested.getOpaque()) {
      reliefRequested.set(true);
    }
  }

  /**
   * Records one cap-rejected new key, arms the accelerated scan and surfaces the flood signal at
   * DEBUG. A sustained rejection means the report cardinality exceeds
   * {@code zeta.worker.max-tracked-keys}; the Worker keeps running either way.
   *
   * @param key the rejected key (used only for the DEBUG line)
   * @return always {@code false}
   */
  @SuppressWarnings("all")
  private boolean reject(String key) {
    requestRelief();
    rejectedNewKeys.increment();
    if (log.isDebugEnabled()) {
      log.debug(
        "New key rejected in {}: tracked-keys cap reached (maxTrackedKeys={}, cumulativeRejected={}, key={})",
        componentName,
        maxTrackedKeys,
        rejectedNewKeys.sum(),
        key
      );
    }
    return false;
  }

  /**
   * Drops the retained sampling hand; the next {@link #tryAdmit} restarts at the map's head.
   *
   * <p>
   * The clear is unconditional, not a {@code tryLock}: the sweep runs exactly when admissions
   * contend the sampler lock, so a {@code tryLock} there would fail exactly when the release is
   * needed and leave the old table pinned for the whole sweep interval. A pass in progress keeps its
   * own local iterator, so clearing the field never touches a running walk.
   */
  public void releaseHand() {
    cursor = null;
  }
}
