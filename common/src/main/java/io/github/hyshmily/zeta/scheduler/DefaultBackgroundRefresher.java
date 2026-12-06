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
package io.github.hyshmily.zeta.scheduler;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.exception.ZetaExceptionHandler;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.*;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Default {@link BackgroundRefresher} coordinating per-key soft refreshes and hard renewals behind
 * a single concurrency limiter and deduplication table.
 *
 * <p><b>Soft refresh vs. hard renewal.</b> A soft refresh replaces the value and re-arms only the
 * soft window while keeping the caller's hard deadline intact. A hard renewal replaces the value
 * and re-arms both soft and hard deadlines from the entry's stored durations. Neither operation
 * resurrects an evicted or invalidated entry.
 *
 * <p><b>Every load runs through the {@link BackgroundReloader}.</b> A soft refresh is triggered by
 * the read path, so its load must be bounded, interruptible and breaker-gated exactly like a
 * foreground miss: without that, a failing source is re-hit on every read of a soft-expired hot key
 * while the breaker is open for the same key's reads.
 *
 * <p><b>In-flight soft-to-hard upgrade.</b> A hard renewal arriving while a soft refresh is active
 * upgrades the ticket atomically via {@link #TICKET_STATE} ({@code SOFT -> UPGRADED_HARD}) and
 * shares its load; if soft settlement already claimed {@code SOFT -> SETTLING_SOFT}, the renewal
 * shares the ticket's completion future and observes {@link RenewOutcome.Skipped#SOFT_REFRESH} once
 * the write-back lands. Soft-only tickets allocate no {@link CompletableFuture}.
 */
@Slf4j
@Internal
public class DefaultBackgroundRefresher implements BackgroundRefresher {

  private static final int FLAG_HARD = 1;
  private static final int FLAG_SETTLING = 1 << 1;
  private static final int FLAG_FROM_SOFT = 1 << 2;
  /**
   * A write replaced the key while this ticket's load was in flight: the snapshot it reserved no
   * longer describes the entry, so settlement must never rebuild one from it.
   */
  private static final int FLAG_SUPERSEDED = 1 << 3;

  private static final int STATE_HARD = FLAG_HARD;
  private static final int STATE_SOFT = FLAG_FROM_SOFT;
  private static final int STATE_UPGRADED_HARD = FLAG_FROM_SOFT | FLAG_HARD;

  private static final CompletableFuture<RenewOutcome> LIMITER_SKIPPED = CompletableFuture.completedFuture(
    RenewOutcome.Skipped.LIMITER
  );
  private static final CompletableFuture<RenewOutcome> ABSENT_SKIPPED = CompletableFuture.completedFuture(
    RenewOutcome.Skipped.ABSENT_OR_EXPIRED
  );

  private static final VarHandle TICKET_STATE;
  private static final VarHandle TICKET_COMPLETION;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.privateLookupIn(RefreshTicket.class, MethodHandles.lookup());
      TICKET_STATE = lookup.findVarHandle(RefreshTicket.class, "state", int.class);
      TICKET_COMPLETION = lookup.findVarHandle(RefreshTicket.class, "completion", Object.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final Semaphore limiter;
  private final TtlPolicy ttlPolicy;
  private final BackgroundReloader reloader;
  private final Cache<String, CacheEntry> cache;
  private final EntryLifecycle entryLifecycle;
  private final ConcurrentHashMap<String, RefreshTicket> refreshes = new ConcurrentHashMap<>();

  /**
   * Creates a background refresher bounded by {@code refreshMaxPools} concurrent loads.
   *
   * @param caffeineCache    the L1 Caffeine cache
   * @param reloader         the guarded background-load path every refresh runs through
   * @param entryLifecycle   entry draft factory and invalidation guard manager
   * @param refreshMaxPools  maximum concurrent refreshes allowed across all keys
   */
  public DefaultBackgroundRefresher(
    Cache<String, CacheEntry> caffeineCache,
    BackgroundReloader reloader,
    EntryLifecycle entryLifecycle,
    int refreshMaxPools
  ) {
    this.cache = caffeineCache;
    this.reloader = reloader;
    this.entryLifecycle = entryLifecycle;
    this.ttlPolicy = entryLifecycle.ttlPolicy();
    this.limiter = new Semaphore(refreshMaxPools);
  }

  /**
   * {@inheritDoc}
   *
   * <p>The limiter itself stays private: handing the {@link Semaphore} out let any caller drain
   * permits or release twice, permanently widening the bound every refresh relies on.
   */
  @Override
  public boolean isRefreshing(String cacheKey) {
    return refreshes.containsKey(cacheKey);
  }

  /** {@inheritDoc} */
  @Override
  public int availablePermits() {
    return limiter.availablePermits();
  }

  /** {@inheritDoc} */
  @Override
  public boolean tryAcquirePermit() {
    return limiter.tryAcquire();
  }

  /** {@inheritDoc} */
  @Override
  public void releasePermit() {
    limiter.release();
  }

  /**
   * {@inheritDoc}
   *
   * <p>Deduplicates against any in-flight refresh for {@code cacheKey} and skips silently when the
   * entry is absent/expired or the concurrency limiter is saturated.
   *
   * @param cacheKey  the physical cache key to refresh
   * @param reader    the value loader producing a stamped {@link VersionedValue}
   * @param softTtlMs the resolved soft TTL in milliseconds for the refreshed entry
   */
  @Override
  public void triggerBackgroundRefresh(
    String cacheKey,
    Supplier<VersionedValue> reader,
    Predicate<Object> admission,
    long softTtlMs
  ) {
    if (refreshes.containsKey(cacheKey)) {
      return;
    }
    submitSoft(cacheKey, softTtlMs, reader, admission);
  }

  /**
   * {@inheritDoc}
   *
   * <p>Upgrades an existing in-flight soft ticket in place when present; otherwise reserves and
   * submits a new hard-renewal ticket.
   *
   * @param cacheKey  the physical cache key to renew
   * @param reader    the value loader producing a stamped {@link VersionedValue}
   * @param admission the caller's {@code isCacheable} rule
   * @return a future completing with the {@link RenewOutcome} once settlement finishes
   */
  @Override
  public CompletableFuture<RenewOutcome> renewHard(
    String cacheKey,
    Supplier<VersionedValue> reader,
    Predicate<Object> admission
  ) {
    RefreshTicket existing = refreshes.get(cacheKey);
    return existing != null ? existing.upgradeToHard() : submitHard(cacheKey, reader, admission);
  }

  /**
   * Marks the key's in-flight ticket as superseded by a newer write, so a renewal that outlives the
   * new entry cannot restore the pre-write value from its own snapshot.
   *
   * @param cacheKey the written key
   */
  @Override
  public void markSuperseded(String cacheKey) {
    RefreshTicket ticket = refreshes.get(cacheKey);
    if (ticket != null) {
      ticket.markSuperseded();
    }
  }

  /**
   * Reserves and submits a soft-refresh ticket without allocating a caller future.
   *
   * @param cacheKey  the physical cache key
   * @param softTtlMs the soft TTL to apply upon settlement
   * @param reader    the stamped value loader
   * @param admission the caller's {@code isCacheable} rule
   */
  private void submitSoft(
    String cacheKey,
    long softTtlMs,
    Supplier<VersionedValue> reader,
    Predicate<Object> admission
  ) {
    CacheEntry snapshot = liveSnapshot(cacheKey);
    if (snapshot == null || !limiter.tryAcquire()) {
      return;
    }
    RefreshTicket ticket = new RefreshTicket(cacheKey, STATE_SOFT, snapshot, softTtlMs, admission, null);
    if (refreshes.putIfAbsent(cacheKey, ticket) != null) {
      limiter.release();
      return;
    }
    dispatchTicket(cacheKey, ticket, reader, false);
  }

  /**
   * Reserves and submits a hard-renewal ticket, upgrading a racing ticket if another thread
   * installed one concurrently.
   *
   * @param cacheKey  the physical cache key
   * @param reader    the stamped value loader
   * @param admission the caller's {@code isCacheable} rule
   * @return a future completing with the renewal outcome
   */
  private CompletableFuture<RenewOutcome> submitHard(
    String cacheKey,
    Supplier<VersionedValue> reader,
    Predicate<Object> admission
  ) {
    CacheEntry snapshot = liveSnapshot(cacheKey);
    if (snapshot == null) {
      return ABSENT_SKIPPED;
    }
    if (!limiter.tryAcquire()) {
      RefreshTicket raced = refreshes.get(cacheKey);
      return raced != null ? raced.upgradeToHard() : LIMITER_SKIPPED;
    }
    CompletableFuture<RenewOutcome> hardFuture = new CompletableFuture<>();
    RefreshTicket ticket = new RefreshTicket(cacheKey, STATE_HARD, snapshot, 0L, admission, hardFuture);
    RefreshTicket raced = refreshes.putIfAbsent(cacheKey, ticket);
    if (raced != null) {
      limiter.release();
      return raced.upgradeToHard();
    }
    dispatchTicket(cacheKey, ticket, reader, true);
    return hardFuture;
  }

  /**
   * Samples the current live resident entry for {@code cacheKey}, returning {@code null} when
   * absent or already logically expired.
   *
   * @param cacheKey the physical cache key
   * @return the live {@link CacheEntry}, or {@code null}
   */
  private @Nullable CacheEntry liveSnapshot(String cacheKey) {
    CacheEntry snapshot = cache.policy().getIfPresentQuietly(cacheKey);
    return snapshot == null || ttlPolicy.isLogicallyExpired(snapshot) ? null : snapshot;
  }

  /**
   * Submits a reserved {@link RefreshTicket} through the {@link BackgroundReloader}, retiring the
   * ticket and releasing the limiter permit if submission throws.
   *
   * <p>A refused submission is the caller's business; a breaker that denies the load is settled here
   * as a skip, because no source call was made and the ticket must not hold its key's reservation.
   *
   * @param cacheKey the physical cache key
   * @param ticket   the installed reservation ticket
   * @param reader   the stamped value loader
   * @param hard     {@code true} for a hard renewal, {@code false} for a soft refresh
   */
  private void dispatchTicket(String cacheKey, RefreshTicket ticket, Supplier<VersionedValue> reader, boolean hard) {
    try {
      reloader.reload(cacheKey, reader).whenComplete(ticket);
    } catch (Throwable t) {
      // Retire before releasing the permit so the next acquirer cannot adopt this failed ticket.
      ticket.retire();
      boolean rejected = t instanceof RejectedExecutionException;
      if (rejected) {
        log.debug("Background refresh rejected by executor (saturated), key={}", cacheKey);
      }
      ticket.complete(rejected ? RenewOutcome.Skipped.EXECUTOR_REJECTED : new RenewOutcome.Failed(t));
      // An Error is never a degradable load outcome, whichever renewal mode submitted it: a hard
      // renewal swallowing it would lose the JVM-level failure entirely, because its caller has
      // only the future to observe and that future reports a plain load failure.
      if (t instanceof Error || (!hard && !rejected)) {
        throw t;
      }
    }
  }

  /**
   * Unwraps a single {@link CompletionException} layer so timeouts and root causes are classified
   * directly.
   *
   * @param failure the async completion failure
   * @return the unwrapped cause, or {@code failure} itself
   */
  private static Throwable unwrapCause(Throwable failure) {
    return failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
  }

  /**
   * Per-key refresh reservation, the resident snapshot it was created for, atomic upgrade state
   * machine, and async completion callback.
   *
   * <p>The ticket keeps the {@link CacheEntry} it sampled, not just its numbers: both the
   * settlement guards and the failed-refresh retry window ask "is the resident still the entry this
   * load was started for?", and a version/deadline comparison cannot answer that. A peer REFRESH
   * that degraded to a soft close, for instance, writes an invalidation tombstone at a version
   * <em>above</em> the resident's while leaving that resident in place; comparing versions then
   * refuses the retry-window close forever, and every read of the soft-expired key starts another
   * load against the failing source. Entry identity is exact and needs no such reasoning.
   */
  private final class RefreshTicket implements BiConsumer<VersionedValue, Throwable> {

    private final String key;
    private final CacheEntry snapshot;
    private final long refreshSoftTtlMs;
    /** The caller's {@code isCacheable} rule, applied to the loaded value before any write. */
    private final Predicate<Object> admission;

    @SuppressWarnings("all")
    private int state;

    /** {@code null} (no waiter) | {@code CompletableFuture<RenewOutcome>} | terminal {@link RenewOutcome}. */
    @SuppressWarnings("all")
    private @Nullable Object completion;

    /**
     * Creates a refresh ticket bound to a live resident snapshot.
     *
     * @param key              the physical cache key
     * @param initialState     {@link #STATE_SOFT} or {@link #STATE_HARD}
     * @param snapshot         the resident this ticket reserved, compared by identity on settlement
     * @param refreshSoftTtlMs the soft TTL to apply on soft settlement
     * @param admission        the caller's {@code isCacheable} rule
     * @param hardFuture       pre-allocated future for hard renewals, or {@code null} for soft
     */
    private RefreshTicket(
      String key,
      int initialState,
      CacheEntry snapshot,
      long refreshSoftTtlMs,
      Predicate<Object> admission,
      @Nullable CompletableFuture<RenewOutcome> hardFuture
    ) {
      this.key = key;
      this.snapshot = snapshot;
      this.refreshSoftTtlMs = refreshSoftTtlMs;
      this.admission = admission;
      this.state = initialState;
      this.completion = hardFuture;
    }

    /**
     * Atomically upgrades a soft ticket to hard renewal if not yet settling, and returns a
     * {@link CompletableFuture} that completes once this ticket's settlement has finished.
     *
     * @return the shared completion future
     */
    @SuppressWarnings("unchecked")
    private CompletableFuture<RenewOutcome> upgradeToHard() {
      // The superseded flag is a write's verdict on this ticket, not part of its mode: mask it out
      // for the comparison so a write that landed mid-load cannot make the upgrade CAS fail
      // silently. The flag stays set in the stored word and the hard bit is OR-ed into it, so the
      // ticket still settles as a renewal (and still refuses to rebuild from a stale snapshot).
      for (;;) {
        int current = (int) TICKET_STATE.getVolatile(this);
        if ((current & ~FLAG_SUPERSEDED) != STATE_SOFT) {
          break;
        }
        if (TICKET_STATE.compareAndSet(this, current, current | FLAG_HARD)) {
          break;
        }
      }
      for (;;) {
        Object current = TICKET_COMPLETION.getVolatile(this);
        if (current instanceof CompletableFuture<?> future) {
          return (CompletableFuture<RenewOutcome>) future;
        }
        if (current instanceof RenewOutcome done) {
          return CompletableFuture.completedFuture(done);
        }
        CompletableFuture<RenewOutcome> created = new CompletableFuture<>();
        if (TICKET_COMPLETION.compareAndSet(this, null, created)) {
          return created;
        }
      }
    }

    /**
     * Publishes the terminal {@link RenewOutcome} and completes any attached waiter future.
     *
     * @param outcome the terminal settlement outcome
     */
    @SuppressWarnings("unchecked")
    private void complete(RenewOutcome outcome) {
      Object previous = TICKET_COMPLETION.getAndSet(this, outcome);
      if (previous instanceof CompletableFuture<?> future) {
        ((CompletableFuture<RenewOutcome>) future).complete(outcome);
      }
    }

    /**
     * Settles the async refresh result or failure, retires the ticket and releases the limiter
     * permit before completing any waiting future so callbacks can safely re-enter.
     *
     * @param loaded  the loaded {@link VersionedValue}, or {@code null}
     * @param failure the execution or timeout failure, or {@code null}
     */
    @Override
    public void accept(@Nullable VersionedValue loaded, @Nullable Throwable failure) {
      RenewOutcome outcome;
      try {
        if (failure != null) {
          Throwable root = unwrapCause(failure);
          settleFailure(root);
          outcome = failureOutcome(root);
        } else if (loaded != null && loaded.value() != null) {
          if (!admits(loaded.value())) {
            // A local refusal is not a source failure and must not be charged to the breaker; it
            // also has nothing to write, so the retry window closes exactly as for an empty answer.
            settleFailure(null);
            outcome = RenewOutcome.Skipped.DECLINED;
          } else {
            boolean hard = settleAsHard();
            outcome = settleLoaded(loaded, hard);
          }
        } else {
          settleFailure(null);
          outcome = RenewOutcome.Failed.EMPTY;
        }
      } catch (Throwable t) {
        ZetaExceptionHandler.handleException("background refresh settlement failed: key=" + key, t);
        outcome = new RenewOutcome.Failed(t);
      } finally {
        // Retire and release before completing so chained callbacks observe a clean reservation slot.
        retire();
      }
      complete(outcome);
    }

    /**
     * Applies the caller's admission rule. A predicate that throws declines the value, exactly like
     * a loader whose {@code isCacheable} throws in the foreground path; the failure is logged here
     * because the settlement converts it into a skip rather than into an exception.
     */
    private boolean admits(Object value) {
      try {
        return admission.test(value);
      } catch (RuntimeException e) {
        log.warn("CacheLoader.isCacheable failed during background refresh: key={}", key, e);
        return false;
      }
    }

    /**
     * Claims the settlement mode. A ticket that is still a pure soft refresh settles softly; every
     * other state — a hard renewal, an upgraded soft ticket, or one already claiming its soft
     * settlement — settles both windows. The superseded bit is masked out of the comparison so a
     * write that lands mid-load cannot turn a soft settlement into a hard one.
     *
     * @return {@code true} when this settlement must re-arm the hard window as well
     */
    private boolean settleAsHard() {
      for (;;) {
        int current = (int) TICKET_STATE.getVolatile(this);
        if ((current & ~FLAG_SUPERSEDED) != STATE_SOFT) {
          return true;
        }
        if (TICKET_STATE.compareAndSet(this, current, current | FLAG_SETTLING)) {
          return false;
        }
      }
    }

    /** Marks this ticket as outlived by a write; the settlement keeps it out of the rebuild path. */
    private void markSuperseded() {
      TICKET_STATE.getAndBitwiseOr(this, FLAG_SUPERSEDED);
    }

    /**
     * Whether a write already replaced the key this ticket reserved.
     */
    private boolean superseded() {
      return ((int) TICKET_STATE.getVolatile(this) & FLAG_SUPERSEDED) != 0;
    }

    /** Removes this ticket from {@link #refreshes} and releases its permit once. */
    private void retire() {
      if (refreshes.remove(key, this)) {
        limiter.release();
      }
    }

    /**
     * Maps a settlement failure to its outcome. A breaker denial is a skip, not a loss: no call
     * reached the source, and charging it as a second failure would double-count the outage that
     * opened the breaker.
     *
     * @param root the unwrapped failure
     * @return the outcome this ticket publishes
     */
    private RenewOutcome failureOutcome(Throwable root) {
      return root instanceof BackgroundReloader.BreakerOpenException
        ? RenewOutcome.Skipped.BREAKER_OPEN
        : new RenewOutcome.Failed(root);
    }

    /**
     * Logs a failure and closes the soft retry window if this ticket originated as a soft refresh.
     *
     * @param failure the root failure, or {@code null} when the loader returned empty
     */
    private void settleFailure(@Nullable Throwable failure) {
      if (failure instanceof TimeoutException) {
        log.warn("Background refresh timed out after {}ms: {}", reloader.timeoutMs(), key);
      } else if (failure instanceof BackgroundReloader.BreakerOpenException) {
        log.debug("Background refresh skipped, circuit breaker open: key={}", key);
      } else if (failure != null) {
        log.warn("Background refresh failed: {}", key, failure);
      }
      if (((int) TICKET_STATE.getVolatile(this) & FLAG_FROM_SOFT) != 0) {
        closeRetryWindow();
      }
    }

    /**
     * Applies a loaded value inside the key's map bin under invalidation, residency, version, and
     * expiry guards, re-arming either both deadlines (hard) or only the soft window (soft).
     *
     * <p><b>A hard renewal restores a resident that expired while its load ran.</b> L1's physical
     * expiry is aligned with the entry's own {@code hardExpireAtMs}, so a load that crosses that
     * deadline enters this bin with {@code entry == null} even though the ticket reserved a live
     * entry a moment earlier. A hard renewal is defined to survive exactly that crossing — it
     * re-arms both windows, which is the expiry-and-reload the caller paid one source query for —
     * so it rebuilds the entry from the ticket's snapshot, the only record of the durations the
     * caller declared. The snapshot itself decides whether the crossing is what happened: it is
     * still hard-valid when the resident was removed for another reason (capacity eviction, an
     * invalidation the tombstone already refused), and then nothing is restored, exactly as for a
     * soft refresh — a settlement never revives a value that was dropped for capacity.
     *
     * <p><b>A write obsoletes the snapshot.</b> A short-TTL write that lands after this ticket
     * reserved its entry, and whose own copy then expires before this load returns, leaves the same
     * {@code entry == null} + expired-snapshot image as a natural crossing. Rebuilding there would
     * resurrect the pre-write value under the old TTL, so {@link #markSuperseded()} refuses it: the
     * snapshot describes a key that no longer exists.
     *
     * @param loaded the loaded value and its pre-load version stamp
     * @param hard   {@code true} to perform hard renewal, {@code false} for soft refresh
     * @return the settlement {@link RenewOutcome}
     */
    private RenewOutcome settleLoaded(VersionedValue loaded, boolean hard) {
      RenewOutcome[] outcome = { RenewOutcome.Skipped.SOFT_REFRESH };
      cache
        .asMap()
        .compute(key, (k, entry) -> {
          // Read inside the bin lock, at the same instant as the resident: a short-TTL write that
          // landed between this ticket's load and the lock expires its own entry, and a superseded
          // flag sampled before the lock would let the settlement rebuild the pre-write value.
          boolean writeSuperseded = superseded();
          if (entryLifecycle.staleAgainstInvalidation(key, loaded.dataVersion())) {
            outcome[0] = RenewOutcome.Skipped.INVALIDATED;
            return entry;
          }
          if (entry == null) {
            if (writeSuperseded) {
              outcome[0] = RenewOutcome.Skipped.NEWER_VALUE;
              return null;
            }
            if (!hard || !ttlPolicy.isLogicallyExpired(snapshot)) {
              outcome[0] = RenewOutcome.Skipped.ABSENT_OR_EXPIRED;
              return null;
            }
          }
          if (entry != null) {
            if (entry.getDataVersion() > snapshot.getDataVersion()) {
              outcome[0] = RenewOutcome.Skipped.NEWER_VALUE;
              return entry;
            }
            if (!hard && ttlPolicy.isLogicallyExpired(entry)) {
              outcome[0] = RenewOutcome.Skipped.ABSENT_OR_EXPIRED;
              return entry;
            }
          }
          CacheEntry base = entry != null ? entry : snapshot;
          EntryDraft draft = entryLifecycle
            .editEntry(base)
            .value(loaded.value())
            .version(Math.max(base.getDataVersion(), loaded.dataVersion()));
          CacheEntry updated = (hard ? draft.rearmExpiry() : draft.softTtl(refreshSoftTtlMs)).build();
          if (hard) {
            outcome[0] = new RenewOutcome.Applied(updated);
          }
          return updated;
        });
      return outcome[0];
    }

    /**
     * Moves the soft deadline to the existing hard deadline after a failed soft refresh so
     * subsequent reads do not hammer a failing source.
     *
     * <p>The guard is the resident's <b>identity</b> against the entry this ticket sampled: any
     * write, invalidation-time soft close, eviction or replacement installs a different
     * {@link CacheEntry}, and a ticket that lost its resident has no retry window to close. A
     * version comparison cannot express that — a peer REFRESH degradation records a tombstone above
     * the resident's own version while deliberately keeping the resident, so a version test saw
     * "stale" on every attempt, never closed the window, and every subsequent read of the
     * soft-expired key launched one more doomed load.
     *
     * <p>A permanent entry has no hard deadline to park the soft window on: closing it there would
     * end soft refresh for that key forever after one failed load, so the window re-arms with the
     * ticket's own soft TTL instead and the entry stays refreshable.
     */
    private void closeRetryWindow() {
      boolean[] closed = { false };
      cache
        .asMap()
        .compute(key, (k, entry) -> {
          if (entry == null || entry != snapshot) {
            return entry;
          }
          closed[0] = true;
          EntryDraft draft = entryLifecycle.editEntry(entry);
          if (entry.getHardExpireAtMs() == Long.MAX_VALUE && refreshSoftTtlMs > 0L) {
            return draft.softTtl(refreshSoftTtlMs).build();
          }
          return draft.softExpiryAt(entry.getHardExpireAtMs()).build();
        });
      if (closed[0]) {
        log.debug("Background soft refresh settled without a value; closed the retry window for key={}", key);
      }
    }
  }
}
