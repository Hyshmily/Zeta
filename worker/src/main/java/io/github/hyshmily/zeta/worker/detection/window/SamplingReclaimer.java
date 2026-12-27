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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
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
 * The walk is a Clock-style sweep hand that resumes where the previous pass stopped. A pass that
 * runs off the tail of the table wraps to the head at most once — a pass that already walked from
 * the head stops there, so no surviving entry is sampled twice in one pass — and a hand whose table
 * it has consumed is dropped when the pass ends. A {@link ConcurrentHashMap} iterator pins the
 * table it was created over, so the periodic sweep drops the hand through {@link #releaseHand()}
 * without taking the sampler lock.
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
  private static final VarHandle CAPACITY_EVICTIONS;

  static {
    try {
      CAPACITY_EVICTIONS = MethodHandles.lookup().findVarHandle(
        SamplingReclaimer.class,
        "capacityEvictions",
        long.class
      );
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final ConcurrentHashMap<String, V> map;

  /**
   * Armed by every refusal at the cap and by a pass that reclaimed entries yet still leaves the table
   * at the cap: either way the periodic sweep should run once with the accelerated threshold.
   */
  private final AtomicBoolean reliefRequested = new AtomicBoolean();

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

  /** Optional edge-triggered callback invoked outside {@link #lock} when relief flips to armed. */
  private volatile @Nullable Runnable onRelief;

  /**
   * Cumulative idle entries reclaimed to admit a new key at the cap. Written by one thread — the
   * holder of {@link #lock} — with release semantics and read lock-free via
   * {@link #CAPACITY_EVICTIONS}; avoiding {@link LongAdder} saves a heap object and atomic RMW
   * overhead inside the lock where writes never contend.
   */
  @GuardedBy("lock")
  private long capacityEvictions;

  /**
   * Monotonic millisecond deadline until which a completed "nothing idle" pass suppresses admissions at the cap;
   * {@link Long#MIN_VALUE} when the window is closed. Written only under {@link #lock}, read lock-free by every
   * admission at the cap.
   */
  private volatile long saturatedUntilMs = Long.MIN_VALUE;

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
    return (long) CAPACITY_EVICTIONS.getAcquire(this);
  }

  /**
   * Creates a reclaimer over the given map.
   *
   * @param map            the map to sample
   * @param sampleSize     the maximum number of entries visited per pass
   * @param maxTrackedKeys the admission cap; {@code <= 0} disables it
   */
  public SamplingReclaimer(ConcurrentHashMap<String, V> map, int sampleSize, long maxTrackedKeys) {
    this(map, sampleSize, maxTrackedKeys, null);
  }

  /**
   * Creates a reclaimer over the given map with an optional edge-triggered relief callback.
   *
   * @param map            the map to sample
   * @param sampleSize     the maximum number of entries visited per pass
   * @param maxTrackedKeys the admission cap; {@code <= 0} disables it
   * @param onRelief       optional callback invoked outside {@link #lock} when relief flips armed
   */
  public SamplingReclaimer(
    ConcurrentHashMap<String, V> map,
    int sampleSize,
    long maxTrackedKeys,
    @Nullable Runnable onRelief
  ) {
    this.map = map;
    this.sampleSize = sampleSize;
    this.maxTrackedKeys = maxTrackedKeys;
    this.onRelief = onRelief;
  }

  /**
   * Registers or clears the edge-triggered relief callback invoked outside {@link #lock}.
   *
   * @param onRelief callback to schedule a prompt relief sweep, or {@code null} to disable
   */
  public void setOnRelief(@Nullable Runnable onRelief) {
    this.onRelief = onRelief;
  }

  /**
   * Consumes the relief signal — armed by every refusal at the cap and by a pass that reclaimed
   * entries yet still leaves the table at the cap. The periodic scan uses it to run once with the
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
   * <p>The size is read again under the lock before a walk: another pass or the periodic sweep can
   * free seats between the cap check and the lock, and walking a table that is already below the cap
   * would evict entries nobody needs to lose while holding the lock against every concurrent
   * arrival. The refusal itself is recorded after the lock is released, so its DEBUG line and its
   * counter never extend the critical section.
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

    long until = saturatedUntilMs;
    if (isSaturated(until) || !lock.tryLock()) {
      // An open window is the newest evidence; a running pass is refused because admitting here
      // would add the entry it is scanning for. This key retries on its next report.
      reject(key);
      return false;
    }

    boolean admitted;
    boolean notifyRelief = false;
    try {
      long count = map.mappingCount();
      if (count < cap) {
        return true;
      }

      long lockedUntil = saturatedUntilMs;
      // A window opened by a pass that finished between the two reads is re-judged; the value read
      // before the lock is the same one only when nothing opened a window since, and an unchanged
      // deadline cannot have expired on a clock that never runs backwards.
      if (lockedUntil != until && isSaturated(lockedUntil)) {
        admitted = false;
      } else {
        int reclaimed = sample((int) Math.min(sampleSize, count), nowSlice, evict);
        long afterCount = map.mappingCount();
        if (reclaimed == 0 && afterCount >= cap) {
          saturatedUntilMs = TimeSource.monotonicMillis() + SATURATION_COOLDOWN_MS;
          // Nothing idle to reclaim: this admission is the saturation, not an exception to it.
          admitted = false;
        } else {
          // A closed window is the common case; the table is only still at the cap during a flood.
          if (lockedUntil != Long.MIN_VALUE) {
            saturatedUntilMs = Long.MIN_VALUE;
          }
          if (afterCount >= cap) {
            notifyRelief = requestRelief();
          }
          admitted = true;
        }
      }
    } finally {
      lock.unlock();
    }
    if (notifyRelief) {
      notifyRelief();
    }
    if (!admitted) {
      reject(key);
    }
    return admitted;
  }

  /**
   * One locked sampling pass: walk at most {@code steps} entries and apply the caller's evictor to
   * each.
   *
   * <p>The hand resumes where the previous pass stopped and wraps to the head at most once: a walk
   * that already started at the head stops when it reaches the tail, so a table that shrank under a
   * resumed pass cannot hand the same survivor to the evictor once per remaining step. A hand that
   * ran out is dropped when the pass ends, so an exhausted iterator does not pin the table array and
   * the entry it last returned until the next pass or the next sweep.
   *
   * <p>The saturation verdict is taken by the caller after this walk, against the map's size as it
   * is then: the periodic sweep does not take the sample lock, so it can release entries during the
   * walk, and a pass over the survivors must not report a saturation that no longer holds.
   *
   * @param steps    the entry budget for this pass, derived from the size read under the lock
   * @param nowSlice the pass's clock sample, passed through to the evictor
   * @param evict    removes the candidate when it is still idle under its own guard
   * @return the number of entries this pass reclaimed
   */
  @GuardedBy("lock")
  private int sample(int steps, long nowSlice, IdleEvictor<V> evict) {
    int reclaimed = 0;
    boolean fromHead = false;
    Iterator<Map.Entry<String, V>> it = cursor;
    for (int i = 0; i < steps; i++) {
      if (it == null || !it.hasNext()) {
        if (fromHead) {
          break;
        }
        it = map.entrySet().iterator();
        fromHead = true;
        if (!it.hasNext()) {
          break;
        }
        cursor = it;
      }
      if (evict.evictIfIdle(it.next(), nowSlice)) {
        reclaimed++;
      }
    }
    if ((it == null || !it.hasNext()) && cursor != null) {
      cursor = null;
    }
    if (reclaimed > 0) {
      CAPACITY_EVICTIONS.setRelease(this, capacityEvictions + reclaimed);
    }
    return reclaimed;
  }

  /**
   * Whether the given saturation deadline is still in the future. While it is, an admission at the
   * cap rejects without taking the sampler lock: repeating the walk would only burn a scan to learn
   * the same answer.
   *
   * @param until the deadline to judge; {@link Long#MIN_VALUE} means no window is open
   * @return {@code true} while the saturation window is open
   */
  private static boolean isSaturated(long until) {
    return until != Long.MIN_VALUE && TimeSource.monotonicMillis() < until;
  }

  /**
   * Arms the relief scan on the {@code false -> true} edge; the read-before-CAS avoids cache-line
   * bounces while relief is already armed.
   *
   * @return {@code true} only for the caller that transitioned relief from {@code false} to {@code true}
   */
  private boolean requestRelief() {
    return !reliefRequested.getOpaque() && reliefRequested.compareAndSet(false, true);
  }

  private void notifyRelief() {
    Runnable callback = onRelief;
    if (callback != null) {
      callback.run();
    }
  }

  /**
   * Records one cap-rejected new key, arms the accelerated scan and surfaces the flood signal at
   * DEBUG. A sustained rejection means the report cardinality exceeds
   * {@code zeta.worker.max-tracked-keys}; the Worker keeps running either way.
   *
   * @param key the rejected key (used only for the DEBUG line)
   */
  private void reject(String key) {
    if (requestRelief()) {
      notifyRelief();
    }
    rejectedNewKeys.increment();
    if (log.isDebugEnabled()) {
      log.debug(
        "New key rejected: tracked-keys cap reached (maxTrackedKeys={}, cumulativeRejected={}, key={})",
        maxTrackedKeys,
        rejectedNewKeys.sum(),
        key
      );
    }
  }

  /**
   * Drops the retained sampling hand; the next {@link #tryAdmit} restarts at the map's head.
   *
   * <p>
   * The clear takes no {@code tryLock}: the sweep runs exactly when admissions contend the sampler
   * lock, so a {@code tryLock} there would fail exactly when the release is needed and leave the old
   * table pinned for the whole sweep interval. A pass in progress keeps its own local iterator, so
   * clearing the field never touches a running walk. The read before the write only skips the store
   * when there is no hand to drop, which is the steady state.
   */
  public void releaseHand() {
    if (cursor != null) {
      cursor = null;
    }
  }
}
