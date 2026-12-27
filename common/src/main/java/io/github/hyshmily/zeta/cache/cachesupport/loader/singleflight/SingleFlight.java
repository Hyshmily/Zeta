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
package io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoadStatus;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.InterruptingAsync;
import jakarta.annotation.PreDestroy;
import java.io.Serial;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.*;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Deduplicates concurrent in-flight loads for the same key: the first caller runs the reader, every
 * concurrent caller joins its result. A bounded Caffeine table of in-flight elections holds the dedup
 * window, a per-prefix {@link CircuitBreakerRegistry} admits loads, and an {@link Executor} runs the
 * elected readers under an interrupting timeout budget.
 *
 * <p><b>Leader commit.</b> A reader result is only useful once it is stored, so the elected leader
 * runs {@code leaderCommit} before the shared future completes; outside a transaction the followers
 * observe a value whose L1 write already happened. The commit callback may itself defer its store to
 * a transaction's {@code afterCommit}, in which case a follower can observe the value before L1 is
 * written and a retry can start a second load. Only the leader commits, so N waiters never queue on
 * one cache bin to write the same entry, and a load killed by {@link #invalidate(String)} commits
 * nothing.
 *
 * <p>The leader owns the whole load lifecycle — breaker admission, reader execution, L1 commit and
 * breaker settlement — and retires its flight from the table <em>before</em> completing the shared
 * future, so woken waiters never re-elect a settled flight. Followers simply join the shared future.
 * Write-path invalidations flag live flights so superseded leaders still return a value to waiting
 * callers without committing stale data to L1.
 *
 * <p><b>Single settlement point.</b> Breaker settlement, the L1 commit and the flight's completion
 * run only inside {@link #finishFlight}, after one thread has claimed the flight's settlement bit.
 * The reader thread never settles on its own, so a load that the timeout interrupts cannot leave a
 * committed value and a success recorded on a flight whose callers already observed a timeout.
 *
 * <p><b>A batch flight keeps that settlement point.</b> A batch read registers one {@link InFlight}
 * per elected key, all pointing at one {@link BatchExecution}; the coordinator owns the shard's one
 * circuit-breaker admission and one settlement right, so the shard is one downstream call in every
 * sense. The rules a batch must not break:
 * <ol>
 *   <li>Only {@link #finishBatch} settles; a reader thread never does, and the timeout path
 *       publishes through the same method.</li>
 *   <li><b>Liveness is unconditional, safety is gated.</b> Every flight's table removal and
 *       exceptional completion is covered by at least one unconditional path — the per-flight
 *       close trigger, {@link #abandonBatch}'s sweep, or the winner's sweep — while the breaker
 *       verdict and the probe release happen only in the {@link InFlight#trySettle()} winner.</li>
 *   <li>A flight leaves the table before it completes, so a woken waiter never re-elects it.</li>
 *   <li>The coordinator token completes <em>after</em> every elected flight: {@link #detach}
 *       tracks the token instead of each key, and would stop rescuing a batch whose token was
 *       already done while a flight was still pending.</li>
 *   <li>An {@link Error} drains the current shard — stop committing, retire and fail the rest —
 *       and then leaves the caller-affine path, so no further shard is dispatched.</li>
 *   <li>{@link #finishBatch} must not throw: it runs inside a {@code whenComplete} callback whose
 *       exception the JDK swallows, which would leave the tail flights unsettled.</li>
 * </ol>
 *
 * <p>The table is a deduplication window, not a cache: {@code maxSize} and the in-flight TTL bound only
 * entries that are still in flight. {@link #invalidatePrefix(String)} extends the kill to one key
 * prefix, so a read that starts after a scoped clear cannot join a load that began before it. The
 * class is not final and its public methods are overridable, so a test double can replace it.
 */
@Slf4j
@Internal
public class SingleFlight {

  /** High-water ratio of {@code inFlightMaxSize} above which backlog debug warnings are emitted. */
  private static final double HIGH_IN_FLIGHT_RATIO = 0.8d;

  /** Sentinel indicating the executor rejected the leader's submission. */
  private static final InFlight REJECTED = new InFlight();

  /** Sentinel indicating the circuit breaker denied admission before creating a flight. */
  private static final InFlight DENIED = new InFlight();

  /** Sentinel indicating this {@link SingleFlight} instance has been closed. */
  private static final InFlight CLOSED = new InFlight();

  private final CircuitBreakerRegistry breakerRegistry;

  /** Maps each business key to the {@link InFlight} currently serving it. */
  private final Cache<String, InFlight> inFlightLoads;

  /**
   * Where a timed-out leader publishes its settlement, keeping breaker settlement, backlog
   * release, L1 commit, and waiter wakeups off the JVM-global {@code orTimeout} delayer thread
   * (design decisions: load protection).
   */
  private final Executor settlementExecutor;

  /** Backlog warning threshold ({@code max(1, (long) (maxSize * 0.8))}). */
  private final long highInFlightThreshold;

  private final int inFlightMaxSize;

  /** Per-reader execution timeout budget in milliseconds (queue wait time is excluded). */
  private final long timeoutMillis;

  private final Executor executor;

  /**
   * Flights that left {@link #inFlightLoads} while still unsettled — evicted, expired, or removed
   * by an explicit invalidation. {@link #close()} still cancels their executor task, and each
   * flight removes itself on completion so this set cannot retain a finished load.
   */
  private final Set<InFlight> detachedActive = ConcurrentHashMap.newKeySet();

  /** Count of readers actively executing right now. */
  private final AtomicInteger runningLoads = new AtomicInteger();

  /** Count of executor-submitted loads not yet settled (observed by the high-water debug guard). */
  private final AtomicInteger pendingLoads = new AtomicInteger();

  /** Cumulative leader execution timeouts (source-degradation signal). */
  private final AtomicLong timeoutCounter = new AtomicLong();

  /** Set before draining flights during shutdown; subsequent elections are suppressed. */
  private final AtomicBoolean closed = new AtomicBoolean();

  /**
   * Creates a load coordinator with millisecond-granularity retention and timeout budgets. The
   * auto-configuration derives {@code ttlMillis} from {@code zeta.load.timeout} and feeds
   * {@code timeoutMillis} from {@code zeta.load.timeout}, both {@link java.time.Duration}s, so a
   * sub-second load budget (for example {@code 500ms}) is representable.
   *
   * @param maxSize            maximum number of concurrent deduplication keys tracked
   * @param ttlMillis          retention bound for an unsettled flight in milliseconds (raised to at
   *                           least {@code timeoutMillis + 1000} so active leaders are not evicted
   *                           prematurely)
   * @param timeoutMillis      per-reader execution budget in milliseconds
   * @param executor           executor running non-caller-affine readers
   * @param settlementExecutor where a timed-out leader publishes its settlement; must not be
   *                           {@code executor}, or a pool wedged in the timed-out loads cannot run
   *                           the settlement that releases their waiters
   * @param breakerRegistry    per-prefix circuit breaker registry
   */
  public SingleFlight(
    int maxSize,
    long ttlMillis,
    long timeoutMillis,
    Executor executor,
    Executor settlementExecutor,
    CircuitBreakerRegistry breakerRegistry
  ) {
    this.executor = executor;
    this.settlementExecutor = settlementExecutor;
    this.breakerRegistry = breakerRegistry;
    this.inFlightMaxSize = maxSize;
    this.timeoutMillis = timeoutMillis;
    this.highInFlightThreshold = Math.max(1L, (long) (maxSize * HIGH_IN_FLIGHT_RATIO));
    this.inFlightLoads = Caffeine.newBuilder()
      .maximumSize(maxSize)
      .expireAfterWrite(Math.max(ttlMillis, timeoutMillis + 1_000L), TimeUnit.MILLISECONDS)
      .evictionListener((@Nullable String key, @Nullable InFlight flight, RemovalCause cause) -> detach(flight))
      .build();
  }

  /**
   * Tracks a flight removed from the deduplication table while still unsettled, so {@link #close()}
   * can cancel a task the table no longer references. The completion callback removes it again, so
   * a flight that settles between the check and the registration cannot linger.
   *
   * <p>The trailing {@code closed} check mirrors {@code submit}: a flight that left the table just
   * before {@code close()} took its snapshot is in neither collection, so this is the only place
   * that can still retire it. Without it a refresh of the table that loses the race leaves a flight
   * (and every thread waiting on it) unsettled until the executor discards the queued task, which
   * {@code shutdownNow} does without completing the future.
   *
   * <p>A batch flight is tracked by its coordinator token instead of itself: one slot and one
   * callback for the whole batch, however many of its keys the table sheds. That is safe only
   * because the token completes after every elected flight (class invariant 4) — tracking it
   * earlier would let a done token hide a still-pending key from {@link #close()}.
   *
   * <p><b>The close remediation leaves this thread.</b> The eviction listener runs inside
   * Caffeine's atomic removal of the very key being detached, so a synchronous {@link #failForClose}
   * would re-enter that removal ({@code failBatchForClose}'s sweep deletes every key of the batch,
   * the current one included) and take the other keys' bin locks while holding this one. Every step
   * is idempotent, so handing the work to {@link #settlementExecutor} — or, when that pool is
   * already gone, running the table-free form — retires the flight without touching the table from
   * the eviction thread.
   *
   * @param flight the detached flight, or {@code null}
   */
  private void detach(@Nullable InFlight flight) {
    if (flight == null || isSentinel(flight) || flight.isDone()) {
      return;
    }
    InFlight tracked = flight.batch != null ? flight.batch.token : flight;
    if (tracked.isDone()) {
      return;
    }
    if (detachedActive.add(tracked)) {
      var unused = tracked.whenComplete((ignored, failure) -> detachedActive.remove(tracked));
    }
    if (closed.get()) {
      // Every step is idempotent: close() may already have processed this flight from either
      // snapshot, and the settlement bit keeps the breaker and the backlog count single-owner.
      detachedActive.remove(tracked);
      failForCloseOffBinLock(flight);
    }
  }

  /**
   * Retires a flight the table shed after {@link #close()} without running anything on the evicting
   * thread's bin lock.
   *
   * <p>A rejected {@link #settlementExecutor} is not a lost flight: {@code close()} already
   * invalidated the whole table, so no key of it can be resolved again, and a key inserted after
   * that sweep is retired by the electing thread's own {@code closed} check. Skipping the table
   * traversal here therefore strands nothing — it only stops the eviction thread from re-entering
   * the removal it is inside.
   *
   * @param flight the flight detached under a shutdown
   */
  private void failForCloseOffBinLock(InFlight flight) {
    try {
      settlementExecutor.execute(() -> failForClose(flight));
    } catch (RejectedExecutionException e) {
      failForClose(flight, new RejectedExecutionException("SingleFlight closed"), false);
    }
  }

  /**
   * Returns whether any circuit breaker shard is currently degrading loads.
   *
   * @return {@code true} if any shard is open or half-open
   */
  public boolean isBreakerDegraded() {
    return breakerRegistry.isAnyDegraded();
  }

  /**
   * Returns whether the circuit breaker shard owning {@code cacheKey} is currently degrading loads.
   *
   * @param cacheKey the business key
   * @return {@code true} if the key's shard is open or half-open
   */
  public boolean isBreakerDegraded(String cacheKey) {
    return breakerRegistry.isDegraded(cacheKey);
  }

  /**
   * Returns whether the circuit breaker shard owning {@code cacheKey} has tripped.
   *
   * <p>{@code OPEN} only: a {@code HALF_OPEN} shard still admits its probe, so a load that failed
   * there failed on its own merits and its caller must see the failure.
   *
   * @param cacheKey the business key
   * @return {@code true} if the key's shard is open
   */
  public boolean isBreakerOpen(String cacheKey) {
    return breakerRegistry.isOpen(cacheKey);
  }

  /**
   * Returns the circuit-breaker shard owning {@code cacheKey}.
   *
   * @param cacheKey the business key
   * @return the shard name (never {@code null})
   */
  public String shardOf(String cacheKey) {
    return breakerRegistry.shardOf(cacheKey);
  }

  /**
   * Returns the number of readers actively executing at this moment (excluding queued tasks).
   *
   * @return the current count of running readers
   */
  public long estimatedInFlightSize() {
    return runningLoads.get();
  }

  /**
   * Returns the cumulative count of leader reader timeouts observed since startup.
   *
   * @return the total leader timeout count
   */
  public long loadTimeoutCount() {
    return timeoutCounter.get();
  }

  /**
   * Deduplicates and loads a single key: elects a leader outside any cache lock, executes its
   * reader either inline ({@code callerRuns == true}) or on {@link #executor}, and classifies the
   * resulting {@link LoaderOutcome}.
   *
   * @param cacheKey     the business key to load
   * @param reader       the value supplier executed at most once per election
   * @param callerRuns   {@code true} to execute the leader's reader on the calling thread
   * @param leaderCommit callback storing the leader's loaded value before followers wake
   * @param <T>          the value type
   * @return the classified {@link LoaderOutcome}; reader failures surface as
   *         {@link LoadStatus#FAILED} rather than throwing
   */
  public <T> LoaderOutcome<T> load(
    String cacheKey,
    Supplier<T> reader,
    boolean callerRuns,
    Consumer<? super T> leaderCommit
  ) {
    if (!callerRuns) {
      return settle(cacheKey, electAndSubmit(cacheKey, reader, leaderCommit));
    }
    if (closed.get()) {
      return settle(cacheKey, CLOSED);
    }
    InFlight reusable = inFlightLoads.getIfPresent(cacheKey);
    if (reusable != null) {
      return settle(cacheKey, reusable);
    }
    Election election = elect(cacheKey);
    InFlight flight = election.flight();
    // close() may have drained and failed the flight between election and dispatch; fall through
    // to settle() so the caller observes the rejection instead of running an orphaned reader.
    if (election.leader() && !flight.isDone()) {
      return runInline(cacheKey, flight, reader, leaderCommit);
    }
    return settle(cacheKey, flight);
  }

  /**
   * Executes a caller-isolated load directly on the calling thread without participating in
   * SingleFlight deduplication, used for transactional loads whose uncommitted values must not be
   * shared with concurrent followers.
   *
   * <p>Circuit breaker admission and settlement still apply.
   *
   * @param cacheKey the business key to load
   * @param reader   the value supplier
   * @param <T>      the value type
   * @return the classified {@link LoaderOutcome}
   */
  public <T> LoaderOutcome<T> loadIsolated(String cacheKey, Supplier<T> reader) {
    if (closed.get()) {
      log.debug("SingleFlight closed, skip isolated load for key={}", cacheKey);
      return LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_EXECUTOR);
    }
    CircuitBreaker breaker = breakerRegistry.breakerFor(cacheKey);
    long stamp = breaker.tryAcquireStamp();
    if (stamp == CircuitBreaker.STAMP_REJECTED) {
      log.debug("CB open, skip isolated load for key={}", cacheKey);
      return LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_BREAKER);
    }

    runningLoads.incrementAndGet();
    try {
      T value = reader.get();
      breaker.onSuccess(stamp);
      return LoaderOutcome.ofNullable(value);
    } catch (Throwable t) {
      Throwable cause = causeOf(t);
      breaker.onFailure(cause, stamp);
      if (t instanceof Error err) {
        throw err;
      }
      if (cause instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return LoaderOutcome.failed(cause);
    } finally {
      runningLoads.decrementAndGet();
    }
  }

  /**
   * Performs a non-blocking deduplicated load: elects and submits on {@link #executor} and returns
   * a {@link CompletableFuture} translating the flight's completion into a {@link LoaderOutcome}.
   *
   * @param cacheKey     the business key to load
   * @param reader       the value supplier executed at most once per election
   * @param leaderCommit callback storing the leader's loaded value before waiters wake
   * @param <T>          the value type
   * @return a future completing with the classified {@link LoaderOutcome} (never exceptionally for
   *         reader failures)
   */
  public <T> CompletableFuture<LoaderOutcome<T>> loadAsync(
    String cacheKey,
    Supplier<T> reader,
    Consumer<? super T> leaderCommit
  ) {
    return settleAsync(cacheKey, electAndSubmit(cacheKey, reader, leaderCommit));
  }

  /**
   * Performs a non-blocking deduplicated load driven by a caller-supplied {@link CompletionStage}
   * without consuming a worker thread from {@link #executor}.
   *
   * <p>Shares {@link #inFlightLoads} and {@link #breakerRegistry} with synchronous {@link #load} and
   * {@link #loadBatch}, so sync and async callers coalesce seamlessly. The caller's returned stage is
   * never mutated; a private driver future enforces {@link #timeoutMillis} and routes timeout
   * settlement through {@link #settlementExecutor} (falling back inline only if rejected during
   * shutdown).
   *
   * @param cacheKey     the business key to load
   * @param asyncReader  supplier producing the asynchronous load stage
   * @param leaderCommit callback storing the leader's loaded value before waiters wake
   * @param <T>          the value type
   * @return a future completing with the classified {@link LoaderOutcome}
   */
  public <T> CompletableFuture<LoaderOutcome<T>> loadStageAsync(
    String cacheKey,
    Supplier<? extends CompletionStage<@Nullable T>> asyncReader,
    Consumer<? super T> leaderCommit
  ) {
    if (closed.get()) {
      return settleAsync(cacheKey, CLOSED);
    }
    InFlight reusable = inFlightLoads.getIfPresent(cacheKey);
    if (reusable != null) {
      return settleAsync(cacheKey, reusable);
    }
    Election election = elect(cacheKey);
    InFlight flight = election.flight();
    if (election.leader() && !flight.isDone()) {
      startStageLeader(cacheKey, flight, asyncReader, leaderCommit);
    }
    return settleAsync(cacheKey, flight);
  }

  /**
   * Non-blocking batch counterpart of {@link #loadBatch}: elects per-key flights across shards and
   * invokes {@code batchReader} once per shard without consuming a worker thread.
   *
   * <p>Shares {@link #inFlightLoads} and {@link #breakerRegistry} with synchronous and single-key
   * callers. Each shard's returned stage is bridged onto a private timed driver future settled via
   * {@link #finishBatch}; timeouts settle on {@link #settlementExecutor}.
   *
   * @param cacheKeys    the distinct business keys to load
   * @param batchReader  source function invoked once per shard with an unmodifiable key set
   * @param leaderCommit per-key commit callback executed before that key's flight completes
   * @param <T>          the value type
   * @return map from each key to its async {@link LoaderOutcome}, preserving input order
   */
  public <T> Map<String, CompletableFuture<LoaderOutcome<T>>> loadBatchStageAsync(
    List<String> cacheKeys,
    Function<? super Set<String>, ? extends CompletionStage<? extends @Nullable Map<String, T>>> batchReader,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    if (cacheKeys.isEmpty()) {
      return new LinkedHashMap<>();
    }
    Map<String, InFlight> flights = new HashMap<>(CollectionSizing.capacity(cacheKeys.size()));
    CircuitBreakerRegistry.forEachShard(
      cacheKeys,
      breakerRegistry::shardOf,
      (shard, shardKeys) -> {
        BatchExecution batch = electShard(shard, shardKeys, flights);
        if (batch != null) {
          startStageBatch(batch, batchReader, leaderCommit);
        }
      },
      () -> rejectReentrant(cacheKeys)
    );
    return collectResults(cacheKeys, flights, this::settleAsync);
  }

  /**
   * Loads a batch of keys through one source call per circuit-breaker shard, electing a flight per
   * key so a single-key read and another batch both join this one instead of querying again.
   *
   * <p>Keys are grouped by {@link CircuitBreakerRegistry#shardOf(String)} because the breaker, not
   * the caller's key order, is the failure domain: admitting a whole batch on its first key's shard
   * would either trip a healthy key family with a sick one or let a sick family's keys past an
   * open breaker. A single-shard batch (the common one-family read) takes a fast path that
   * allocates no grouping map. Shards are dispatched independently and every shard's
   * {@code batchReader} call carries exactly the misses this call elected in that shard.
   *
   * <p>With {@code callerRuns} the shards run inline one after another —
   * {@code elect(s) → run(s) → elect(s+1)} — never {@code elect(all) → run(all)}: a key of a shard
   * elected but not yet running has no running thread, so a reader that reads it would join a
   * flight the same thread is about to run and deadlock.
   *
   * @param cacheKeys    the distinct business keys to load (deduplicated at the facade boundary)
   * @param batchReader  the source call, invoked once per shard with an unmodifiable key set
   * @param callerRuns   {@code true} to execute each shard's source call on the calling thread
   * @param leaderCommit per-key commit of a loaded value, run before that key's flight completes
   * @param <T>          the value type
   * @return map from each key to its {@link LoaderOutcome}, preserving input order
   */
  public <T> Map<String, LoaderOutcome<T>> loadBatch(
    List<String> cacheKeys,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    boolean callerRuns,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    return executeBatch(cacheKeys, batchReader, callerRuns, leaderCommit, this::settle);
  }

  /**
   * Non-blocking entry point for one shard whose keys the caller has already grouped and
   * deduplicated through {@link #shardOf(String)}.
   *
   * <p>Skips per-key deduplication and breaker-prefix hashing so a caller that already resolved
   * the shard does not pay for either a second time.
   *
   * @param shard             the breaker shard every key belongs to
   * @param distinctShardKeys the distinct keys of this shard, in the caller's order
   * @param batchReader       the source call, invoked once with an unmodifiable key set
   * @param leaderCommit      per-key commit of a loaded value, run before that key's flight completes
   * @param <T>               the value type
   * @return map from each key to its async {@link LoaderOutcome}, preserving the caller's order
   */
  public <T> Map<String, CompletableFuture<LoaderOutcome<T>>> loadShardAsync(
    String shard,
    Collection<String> distinctShardKeys,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    if (distinctShardKeys.isEmpty()) {
      return new LinkedHashMap<>();
    }
    Map<String, InFlight> flights = new HashMap<>(CollectionSizing.capacity(distinctShardKeys.size()));
    dispatchShard(shard, distinctShardKeys, flights, batchReader, false, leaderCommit);
    return collectResults(distinctShardKeys, flights, this::settleAsync);
  }

  private <T, R> Map<String, R> executeBatch(
    List<String> cacheKeys,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    boolean callerRuns,
    BiConsumer<String, ? super T> leaderCommit,
    BiFunction<String, InFlight, R> finisher
  ) {
    if (cacheKeys.isEmpty()) {
      return new LinkedHashMap<>();
    }

    Map<String, InFlight> flights = dispatchAllShards(cacheKeys, batchReader, callerRuns, leaderCommit);
    return collectResults(cacheKeys, flights, finisher);
  }

  private static <R> Map<String, R> collectResults(
    Collection<String> keys,
    Map<String, InFlight> flights,
    BiFunction<String, InFlight, R> finisher
  ) {
    Map<String, R> results = new LinkedHashMap<>(CollectionSizing.capacity(keys.size()));
    for (String key : keys) {
      results.put(key, finisher.apply(key, Objects.requireNonNull(flights.get(key), key)));
    }
    return results;
  }

  /**
   * Batch form of {@link #loadIsolated(String, Supplier)}: one source call per shard on
   * the calling thread, no deduplication and no sharing, for a read inside a read-write
   * transaction whose uncommitted rows must not be handed to another thread.
   *
   * <p>Failure isolation matches {@code HotKeyCache}'s per-key batch loop: a shard's non-{@link
   * Error} failure becomes a {@link LoadStatus#FAILED} outcome for that shard's keys and the
   * remaining shards still run, while an {@code Error} settles its shard's breaker and is rethrown
   * so the caller stops issuing source calls after a fatal condition.
   *
   * @param cacheKeys   the distinct business keys to load (deduplicated at the facade boundary)
   * @param batchReader the source call, invoked once per shard with an unmodifiable key set
   * @param <T>         the value type
   * @return map from each key to its {@link LoaderOutcome}, preserving input order
   */
  public <T> Map<String, LoaderOutcome<T>> loadBatchIsolated(
    List<String> cacheKeys,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader
  ) {
    Map<String, LoaderOutcome<T>> outcomes = new LinkedHashMap<>(CollectionSizing.capacity(cacheKeys.size()));
    if (cacheKeys.isEmpty()) {
      return outcomes;
    }
    CircuitBreakerRegistry.forEachShard(
      cacheKeys,
      breakerRegistry::shardOf,
      (shard, shardKeys) -> settleIsolatedShard(shard, shardKeys, batchReader, outcomes),
      null
    );
    return outcomes;
  }

  /**
   * Removes a key's active flight from the deduplication table and flags it as invalidated so a
   * running leader completes for its waiters without committing stale data to L1.
   *
   * @param cacheKey the business key to invalidate
   */
  public void invalidate(String cacheKey) {
    InFlight flight = inFlightLoads.asMap().remove(cacheKey);
    if (flight != null) {
      flight.markInvalidated();
      detach(flight);
    }
  }

  /**
   * Flags every flight in the deduplication table as invalidated and removes it. Marking matters:
   * a leader that has captured its flight but not yet committed sees the invalidated bit and drops
   * its result, while a new load after the removal starts a fresh flight. Existing joiners settle
   * against the marked flight rather than waiting for a commit that will never land.
   *
   * <p>Each key is removed through {@link #invalidate(String)} rather than one table-wide clear: a
   * clear removes a live flight as an explicit removal, which Caffeine reports through the removal
   * listener, never the eviction listener, so the flight it removed would reach neither
   * {@link #detachedActive} nor {@link #close()}'s snapshot. A load elected after the traversal
   * passed its key is left running — its stamp outranks the clear's — and stays visible to
   * {@link #close()}.
   */
  public void invalidateAll() {
    for (String key : inFlightLoads.asMap().keySet()) {
      invalidate(key);
    }
  }

  /**
   * Invalidates every active flight whose key starts with {@code prefix}, leaving flights elected
   * after traversal begins untouched.
   *
   * @param prefix the business key prefix
   */
  public void invalidatePrefix(String prefix) {
    for (String key : inFlightLoads.asMap().keySet()) {
      if (key.startsWith(prefix)) {
        invalidate(key);
      }
    }
  }

  /**
   * Marks this coordinator closed, cancels every queued or running executor task, and fails every
   * remaining in-flight entry (including one already detached from the table) with
   * {@link RejectedExecutionException} so waiting threads unblock cleanly before executor shutdown
   * drains queued tasks.
   */
  @PreDestroy
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    // A flight can leave the table while an executor task is still queued; close() must cancel
    // those too, or a shutdownNow that discards queued work leaves every waiter blocked forever.
    Set<InFlight> stranded = new LinkedHashSet<>(inFlightLoads.asMap().values());
    stranded.addAll(detachedActive);
    inFlightLoads.invalidateAll();
    detachedActive.clear();
    if (stranded.isEmpty()) {
      return;
    }
    RejectedExecutionException closedError = new RejectedExecutionException("SingleFlight closed");
    // Settle every waiter before cancelling any task: cancelling a running leader can free the
    // executor to start a queued follower whose flight is not yet settled, letting it commit a
    // value after close() already promised suppression.
    for (InFlight flight : stranded) {
      settleForClose(flight, closedError, true);
    }
    for (InFlight flight : stranded) {
      cancelForClose(flight);
    }
  }

  /**
   * Elects a flight for {@code key} and submits the reader on {@link #executor} if this caller
   * won an active election.
   *
   * @param key          the business key
   * @param reader       the value supplier
   * @param leaderCommit the leader L1 commit callback
   * @param <T>          the value type
   * @return the flight or suppression sentinel to join
   */
  private <T> InFlight electAndSubmit(String key, Supplier<T> reader, Consumer<? super T> leaderCommit) {
    if (closed.get()) {
      return CLOSED;
    }
    InFlight reusable = inFlightLoads.getIfPresent(key);
    if (reusable != null) {
      return reusable;
    }
    Election election = elect(key);
    InFlight flight = election.flight();
    return election.leader() && !flight.isDone() ? submit(key, flight, reader, leaderCommit) : flight;
  }

  /**
   * Elects a new leader flight for {@code key} under circuit breaker admission, assuming the caller
   * already ran the lock-free {@code closed} and {@code getIfPresent} fast path.
   *
   * @param key the business key
   * @return the {@link Election} indicating the flight (or sentinel) and whether this caller won
   */
  private Election elect(String key) {
    CircuitBreaker breaker = breakerRegistry.breakerFor(key);
    InFlight[] created = new InFlight[1];
    InFlight flight;
    try {
      flight = inFlightLoads
        .asMap()
        .computeIfAbsent(key, k -> {
          long stamp = breaker.tryAcquireStamp();
          if (stamp == CircuitBreaker.STAMP_REJECTED) {
            return null;
          }
          InFlight candidate = new InFlight(breaker, stamp);
          created[0] = candidate;
          return candidate;
        });
    } catch (RuntimeException | Error e) {
      InFlight candidate = created[0];
      if (candidate != null) {
        tryAbandonBreaker(candidate);
      }
      throw e;
    }

    boolean leader = flight != null && flight == created[0];
    if (leader && closed.get()) {
      // Unconditionally retire and fail: close() may have already swept the table or a concurrent
      // invalidate(key) may have removed the entry while a follower already joined.
      abortLeaderElection(key, flight, new RejectedExecutionException("SingleFlight closed"));
      return new Election(CLOSED, false);
    }
    return flight == null ? new Election(DENIED, false) : new Election(flight, leader);
  }

  /**
   * Submits an elected leader's reader task to {@link #executor} with an interrupting timeout and
   * wires completion settlement. A task that reaches the executor after the flight was settled —
   * closed, abandoned, or cancelled while queued — exits without calling the reader, so no
   * downstream source call is spent on a result that can no longer be committed.
   *
   * <p>{@link #finishFlight} runs on the thread that publishes the outcome: the leader's own worker
   * thread for a normal completion, {@link #settlementExecutor} for a timeout. Either way it stays
   * off the shared timer thread.
   *
   * @param key    the business key
   * @param flight the elected leader flight
   * @param reader the value supplier
   * @param commit the leader L1 commit callback
   * @param <T>    the value type
   * @return {@code flight} on submission success, or {@link #REJECTED} on executor rejection
   */
  @SuppressWarnings("unchecked")
  private <T> InFlight submit(String key, InFlight flight, Supplier<T> reader, Consumer<? super T> commit) {
    try {
      CompletableFuture<Object> submitted = submitReader(flight, () ->
        flight.isDone() ? null : executeLeaderTask(flight, reader)
      );
      flight.attachTask(submitted);
      var unused = submitted.whenComplete((result, error) ->
        finishFlightQuietly(key, flight, (T) result, error, commit)
      );
    } catch (RuntimeException | Error e) {
      abortLeaderElection(key, flight, e);
      if (e instanceof RejectedExecutionException) {
        return REJECTED;
      }
      throw e;
    }
    // close() may have drained the table between elect() and this submission; retiring the flight
    // here (before cancelling the task) keeps its waiters classified as a suppression instead of
    // letting the cancellation settle the breaker as a failure. Abandoning is idempotent, so a
    // close() that already took this flight leaves nothing behind.
    if (closed.get()) {
      inFlightLoads.asMap().remove(key, flight);
      failForClose(flight);
    }
    return flight;
  }

  @SuppressWarnings("unchecked")
  private <T> void startStageLeader(
    String key,
    InFlight flight,
    Supplier<? extends CompletionStage<@Nullable T>> asyncReader,
    Consumer<? super T> commit
  ) {
    CompletableFuture<Object> driver = newDriver(flight);
    AtomicBoolean runningDecremented = new AtomicBoolean();
    runningLoads.incrementAndGet();
    flight.attachTask(driver);
    var unused = driver.whenComplete((result, error) -> {
      if (runningDecremented.compareAndSet(false, true)) {
        runningLoads.decrementAndGet();
      }
      if (error != null && unwrapTransport(error) instanceof TimeoutException) {
        settleOnPool(() -> finishFlightQuietly(key, flight, null, error, commit));
      } else {
        finishFlightQuietly(key, flight, (T) result, error, commit);
      }
    });
    if (closed.get() || flight.isDone()) {
      driver.cancel(true);
      inFlightLoads.asMap().remove(key, flight);
      failForClose(flight);
      return;
    }

    CompletionStage<@Nullable T> stage = null;
    Throwable syncError = null;
    flight.runningThreadId = Thread.currentThread().getId();
    try {
      stage = asyncReader.get();
    } catch (Throwable t) {
      syncError = t;
    } finally {
      flight.runningThreadId = 0L;
    }
    if (syncError != null) {
      driver.completeExceptionally(toStageFailure(syncError));
      if (syncError instanceof Error err) {
        throw err;
      }
      return;
    }
    if (stage == null) {
      driver.complete(null);
      return;
    }
    try {
      var unusedObserved = stage.whenComplete((value, error) -> {
        if (error != null) {
          driver.completeExceptionally(toStageFailure(error));
        } else {
          driver.complete(value);
        }
      });
    } catch (Throwable t) {
      driver.completeExceptionally(toStageFailure(t));
      if (t instanceof Error err) {
        throw err;
      }
    }
    if (closed.get()) {
      inFlightLoads.asMap().remove(key, flight);
      failForClose(flight);
    }
  }

  @SuppressWarnings("unchecked")
  private <T> void startStageBatch(
    BatchExecution batch,
    Function<? super Set<String>, ? extends CompletionStage<? extends @Nullable Map<String, T>>> batchReader,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    if (closed.get() || batch.token.isSettled()) {
      abandonBatch(batch, new RejectedExecutionException("SingleFlight closed"));
      return;
    }
    CompletableFuture<Object> driver = newDriver(batch.token);
    AtomicBoolean runningDecremented = new AtomicBoolean();
    runningLoads.incrementAndGet();
    batch.token.attachTask(driver);
    var unused = driver.whenComplete((result, error) -> {
      if (runningDecremented.compareAndSet(false, true)) {
        runningLoads.decrementAndGet();
      }
      if (error != null && unwrapTransport(error) instanceof TimeoutException) {
        settleOnPool(() -> finishBatchQuietly(batch, null, error, leaderCommit));
      } else {
        finishBatchQuietly(batch, (Map<String, T>) result, error, leaderCommit);
      }
    });

    Set<String> requested = Collections.unmodifiableSet(batch.elected.keySet());
    CompletionStage<? extends @Nullable Map<String, T>> stage = null;
    Throwable syncError = null;
    batch.token.runningThreadId = Thread.currentThread().getId();
    try {
      stage = batchReader.apply(requested);
    } catch (Throwable t) {
      syncError = t;
    } finally {
      batch.token.runningThreadId = 0L;
    }
    if (syncError != null) {
      driver.completeExceptionally(toStageFailure(syncError));
      if (syncError instanceof Error err) {
        throw err;
      }
      return;
    }
    if (stage == null) {
      driver.complete(Map.of());
      return;
    }
    try {
      var unusedObserved = stage.whenComplete((raw, error) -> {
        if (error != null) {
          driver.completeExceptionally(toStageFailure(error));
          return;
        }
        try {
          driver.complete(snapshotBatchResult(requested, raw));
        } catch (Throwable t) {
          driver.completeExceptionally(toStageFailure(t));
        }
      });
    } catch (Throwable t) {
      driver.completeExceptionally(toStageFailure(t));
      if (t instanceof Error err) {
        throw err;
      }
    }
    if (closed.get()) {
      abandonBatch(batch, new RejectedExecutionException("SingleFlight closed"));
    }
  }

  private CompletableFuture<Object> newDriver(InFlight token) {
    int backlog = pendingLoads.incrementAndGet();
    token.claimPending();
    if (backlog > highInFlightThreshold) {
      log.debug("SingleFlight stage in-flight queue is high: {}/{}", backlog, inFlightMaxSize);
    }
    CompletableFuture<Object> driver = new CompletableFuture<>();
    driver.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    return driver;
  }

  private void settleOnPool(Runnable action) {
    try {
      settlementExecutor.execute(action);
    } catch (RejectedExecutionException rejected) {
      action.run();
    }
  }

  private static Throwable toStageFailure(Throwable error) {
    Throwable unwrapped = unwrapTransport(error);
    return unwrapped instanceof Error ? unwrapped : new ReaderFailure(error);
  }

  /**
   * Submits a reader task to {@link #executor} under {@link InterruptingAsync}, accounts for its
   * backlog slot in {@link #pendingLoads}, and logs when admission crosses
   * {@link #highInFlightThreshold}.
   *
   * @param flight the leader flight
   * @param reader the wrapped reader task
   * @return the underlying execution future
   */
  private CompletableFuture<Object> submitReader(InFlight flight, Supplier<Object> reader) {
    int backlog = pendingLoads.incrementAndGet();
    try {
      CompletableFuture<Object> submitted = InterruptingAsync.supplyAsync(
        reader,
        executor,
        timeoutMillis,
        TimeUnit.MILLISECONDS,
        settlementExecutor
      );
      flight.claimPending();
      if (backlog > highInFlightThreshold) {
        log.debug("SingleFlight executor in-flight queue is high: {}/{}", backlog, inFlightMaxSize);
      }
      return submitted;
    } catch (RuntimeException | Error e) {
      pendingLoads.decrementAndGet();
      throw e;
    }
  }

  /**
   * Executes the leader's reader on the calling thread without an executor timeout so caller
   * transaction, security context, and MDC remain intact.
   *
   * @param key    the business key
   * @param flight the elected leader flight
   * @param reader the value supplier
   * @param commit the leader L1 commit callback
   * @param <T>    the value type
   * @return the classified {@link LoaderOutcome}
   */
  private <T> LoaderOutcome<T> runInline(String key, InFlight flight, Supplier<T> reader, Consumer<? super T> commit) {
    T value;
    try {
      value = executeLeaderTask(flight, reader);
    } catch (Throwable t) {
      if (causeOf(t) instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      finishFlightQuietly(key, flight, null, t, commit);
      // An Error leaves the flight settled first, then propagates: this is a synchronous entry, and
      // every other synchronous variant ({@code loadIsolated}, {@code loadBatchIsolated},
      // {@code runInlineBatch}) already rethrows it. Reporting it as a load failure here let a
      // caller treat an OOM or a StackOverflowError as an ordinary miss.
      if (t instanceof Error err) {
        throw err;
      }
      return failureOutcome(t);
    }
    Throwable commitError = finishFlight(key, flight, value, null, commit);
    if (commitError instanceof Error err) {
      throw err;
    }
    return commitError != null ? failureOutcome(commitError) : LoaderOutcome.ofNullable(value);
  }

  /**
   * Executes the leader's reader and tags every non-{@link Error} failure as a
   * {@link ReaderFailure}, so join-side classification never confuses a reader-thrown
   * {@link TimeoutException} with a coordinator timeout.
   *
   * <p>Settlement, the L1 commit and breaker accounting happen once in {@link #finishFlight}: the
   * reader thread observes the outcome but never decides it.
   *
   * @param flight the leader flight
   * @param reader the value supplier
   * @param <T>    the value type
   * @return the loaded value, which may be {@code null}
   */
  private <T> @Nullable T executeLeaderTask(InFlight flight, Supplier<T> reader) {
    runningLoads.incrementAndGet();
    flight.runningThreadId = Thread.currentThread().getId();
    try {
      return reader.get();
    } catch (Throwable t) {
      if (t instanceof Error err) {
        throw err;
      }
      throw new ReaderFailure(t);
    } finally {
      flight.runningThreadId = 0L;
      runningLoads.decrementAndGet();
    }
  }

  /** Settles a flight when callers observe the outcome through the shared future. */
  @SuppressWarnings("ThrowableNotThrown")
  private <T> void finishFlightQuietly(
    String key,
    InFlight flight,
    @Nullable T result,
    @Nullable Throwable error,
    Consumer<? super T> commit
  ) {
    finishFlight(key, flight, result, error, commit);
  }

  /**
   * Retires {@code flight} from the deduplication table, releases its backlog slot, settles the
   * circuit breaker, commits the leader's value, and completes the shared future — the flight's
   * single settlement point.
   *
   * <p>Only the winner of {@link InFlight#trySettle()} reaches the breaker, the commit or the
   * completion. A later caller is the cancellation callback of a flight {@link #close()} or
   * {@link #detach(InFlight)} already settled — a running leader that ignores its interrupt, or a
   * queued task the executor drops — and has nothing left to release. It must also stay out of the
   * table (the detach hook runs inside Caffeine's eviction notification for the same key, so a
   * nested removal re-enters the removal it is part of) and out of the metrics (a leader timeout
   * that lands after a shutdown already answered the waiters with a suppression must not raise the
   * source-degradation signal).
   *
   * <p>The error is classified after unwrapping transport envelopes, so a coordinator timeout that
   * arrives wrapped in a {@link CompletionException} still reaches the timeout counter and is not
   * logged as a join failure. A {@link ReaderFailure}-wrapped timeout is a reader failure and is
   * counted as one, matching {@link #failureOutcome(Throwable)}.
   *
   * @param key    the business key
   * @param flight the leader flight being finalized
   * @param result the loaded value, or {@code null}
   * @param error  the execution error or timeout, or {@code null} on success
   * @param commit the leader L1 commit callback
   * @param <T>    the value type
   * @return the commit failure that made this load fail, or {@code null} when nothing failed
   */
  private <T> @Nullable Throwable finishFlight(
    String key,
    InFlight flight,
    @Nullable T result,
    @Nullable Throwable error,
    Consumer<? super T> commit
  ) {
    releasePending(flight);
    if (flight.isDone() || !flight.trySettle()) {
      return null;
    }

    if (error == null) {
      CircuitBreaker breaker = flight.breaker();
      if (breaker != null) {
        // Settle before the commit so a local admission or TTL failure never masquerades as a
        // downstream data-source failure for the same stamp.
        breaker.onSuccess(flight.stamp());
      }

      Throwable commitError =
        result != null && !flight.isInvalidated() ? commitLeaderValue(flight, result, commit) : null;
      boolean retired = inFlightLoads.asMap().remove(key, flight);
      if (commitError != null) {
        flight.completeExceptionally(commitError);
        if (retired) {
          log.warn("singleflight commit failed: key={}", key, commitError);
        }
        return commitError;
      }

      flight.complete(result);
      return null;
    }
    boolean retired = inFlightLoads.asMap().remove(key, flight);
    boolean warnable = settleFailureOnBreaker(flight, unwrapTransport(error));
    flight.completeExceptionally(error);
    if (retired && warnable) {
      log.warn("singleflight join failed: key={}", key, error);
    }
    return error;
  }

  /**
   * Settles a flight or batch failure against its circuit breaker and timeout counter.
   *
   * <p>A cancellation is the coordinator's own shutdown cancelling a queued task, never a source
   * outcome: {@link #unwrapTransport} stops at {@link ReaderFailure}, so a reader that threw
   * {@link CancellationException} itself stays a reader failure.
   *
   * @param token   the flight or batch coordinator token
   * @param failure the unwrapped execution failure
   * @return {@code true} when the failure is unexpected (neither timeout nor cancellation)
   */
  private boolean settleFailureOnBreaker(InFlight token, Throwable failure) {
    boolean timedOut = failure instanceof TimeoutException;
    boolean cancelled = failure instanceof CancellationException;
    CircuitBreaker breaker = token.breaker();
    if (breaker != null) {
      if (cancelled) {
        breaker.onAbandoned(token.stamp());
      } else {
        breaker.onFailure(causeOf(failure), token.stamp());
      }
    }
    if (timedOut) {
      timeoutCounter.incrementAndGet();
    }
    return !timedOut && !cancelled;
  }

  /**
   * Runs the leader's L1 commit behind the flight's re-entrancy guard. The flight is still in the
   * deduplication table and not yet complete while the commit runs, so a commit callback that reads
   * the same key would join this very flight and block on it; the guard turns that into the
   * re-entrant-load error the callers already know.
   *
   * @param flight the leader flight
   * @param value  the loaded value to commit
   * @param commit the leader L1 commit callback
   * @param <T>    the value type
   * @return the tagged commit failure, or {@code null} when the commit succeeded
   */
  private <T> @Nullable Throwable commitLeaderValue(InFlight flight, T value, Consumer<? super T> commit) {
    flight.runningThreadId = Thread.currentThread().getId();
    try {
      commit.accept(value);
      return null;
    } catch (Throwable t) {
      return t instanceof Error ? t : new ReaderFailure(t);
    } finally {
      flight.runningThreadId = 0L;
    }
  }

  /**
   * Undoes a leader election that failed before executor submission by retiring the flight,
   * releasing any reserved probe, and failing waiting followers.
   *
   * @param key    the business key
   * @param flight the aborted leader flight
   * @param cause  the exception preventing submission
   */
  private void abortLeaderElection(String key, InFlight flight, Throwable cause) {
    inFlightLoads.asMap().remove(key, flight);
    releasePending(flight);
    abandonFlight(flight, cause);
    flight.cancelTask();
  }

  /**
   * Releases a stranded flight's backlog slot, fails joined waiters with a shutdown suppression
   * before cancelling the executor task, and cancels the task itself.
   *
   * @param flight the flight being retired on close
   */
  private void failForClose(InFlight flight) {
    failForClose(flight, new RejectedExecutionException("SingleFlight closed"), true);
  }

  private void failForClose(InFlight flight, RejectedExecutionException cause, boolean removeFromTable) {
    settleForClose(flight, cause, removeFromTable);
    cancelForClose(flight);
  }

  /** Releases waiters and settles the breaker without cancelling the executor task. */
  private void settleForClose(InFlight flight, RejectedExecutionException cause, boolean removeFromTable) {
    BatchExecution batch = flight.batch;
    if (batch != null) {
      if (!flight.isDone()) {
        releasePending(batch.token);
        if (tryAbandonBreaker(batch.token)) {
          if (flight != batch.token) {
            flight.completeExceptionally(cause);
          }
          if (removeFromTable) {
            retireAndFailEntries(batch, cause);
          } else {
            for (InFlight elected : batch.elected.values()) {
              elected.completeExceptionally(cause);
            }
          }
          batch.token.complete(null);
        }
      }
      return;
    }
    releasePending(flight);
    abandonFlight(flight, cause);
  }

  /** Cancels the executor task belonging to a flight or its batch coordinator token. */
  private static void cancelForClose(InFlight flight) {
    BatchExecution batch = flight.batch;
    if (batch != null) {
      batch.token.cancelTask();
    } else {
      flight.cancelTask();
    }
  }

  /**
   * Releases the breaker probe (at most once) and completes {@code flight} exceptionally only when
   * this caller won the single settlement right.
   *
   * @param flight the flight being abandoned
   * @param cause  the failure to propagate to joined waiters
   */
  private static void abandonFlight(InFlight flight, Throwable cause) {
    if (tryAbandonBreaker(flight)) {
      flight.completeExceptionally(cause);
    }
  }

  /** Claims the single settlement right on {@code flight} and releases its breaker probe slot. */
  private static boolean tryAbandonBreaker(InFlight flight) {
    if (!flight.trySettle()) {
      return false;
    }
    CircuitBreaker breaker = flight.breaker();
    if (breaker != null) {
      breaker.onAbandoned(flight.stamp());
    }
    return true;
  }

  /**
   * Elects and dispatches every circuit-breaker shard in {@code distinct}, failing fast on
   * multi-shard self-re-entry before dispatching the first shard.
   */
  private <T> Map<String, InFlight> dispatchAllShards(
    List<String> distinct,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    boolean callerRuns,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    Map<String, InFlight> flights = new HashMap<>(CollectionSizing.capacity(distinct.size()));
    CircuitBreakerRegistry.forEachShard(
      distinct,
      breakerRegistry::shardOf,
      (shard, shardKeys) -> dispatchShard(shard, shardKeys, flights, batchReader, callerRuns, leaderCommit),
      () -> rejectReentrant(distinct)
    );
    return flights;
  }

  /** Fails fast if any key in {@code distinct} is already running on the calling thread. */
  private void rejectReentrant(List<String> distinct) {
    for (String key : distinct) {
      InFlight existing = inFlightLoads.getIfPresent(key);
      if (existing != null && existing.isRunningOnCurrentThread()) {
        throw reentrantLoad(key);
      }
    }
  }

  /**
   * Elects and dispatches one shard's batch. When nothing is elected — every key already had a
   * flight, the breaker denied admission, or the coordinator is closed — {@code flights} already
   * holds a sentinel or the joined flight for each key, and the caller settles those like any other.
   *
   * @param shard        the breaker shard these keys share
   * @param keys         the distinct keys of this shard
   * @param flights      accumulator receiving one flight (or sentinel) per key
   * @param batchReader  the shard's single source call
   * @param callerRuns   {@code true} to run the shard inline instead of submitting it
   * @param leaderCommit per-key commit of a loaded value
   * @param <T>          the value type
   */
  private <T> void dispatchShard(
    String shard,
    Collection<String> keys,
    Map<String, InFlight> flights,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    boolean callerRuns,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    BatchExecution batch = electShard(shard, keys, flights);
    if (batch == null) {
      return;
    }
    if (callerRuns) {
      runInlineBatch(batch, batchReader, leaderCommit);
    } else {
      submitBatch(batch, batchReader, leaderCommit);
    }
  }

  /**
   * Elects one flight per key of a shard under a single breaker admission, joining whatever flight
   * another caller already installed.
   *
   * <p>Three phases, in this order: join every existing flight without touching the breaker (failing
   * fast on same-thread re-entry before admitting any new shard work); take the shard's one stamp;
   * then claim each remaining key with {@code putIfAbsent}. A key another thread claimed in the
   * meantime becomes a follower of that thread's flight, and a batch whose every candidate was
   * claimed that way returns its stamp with {@link CircuitBreaker#onAbandoned(long)} so a
   * {@code HALF_OPEN} probe slot is never leaked.
   *
   * @param shard   the breaker shard these keys share
   * @param keys    the distinct keys of this shard
   * @param flights accumulator receiving one flight (or sentinel) per key
   * @return the batch to dispatch, or {@code null} when nothing was elected
   */
  private @Nullable BatchExecution electShard(String shard, Collection<String> keys, Map<String, InFlight> flights) {
    List<String> candidates = null;
    for (String key : keys) {
      InFlight reusable = inFlightLoads.getIfPresent(key);
      if (reusable != null) {
        if (reusable.isRunningOnCurrentThread()) {
          throw reentrantLoad(key);
        }
        flights.put(key, reusable);
      } else {
        if (candidates == null) {
          candidates = new ArrayList<>(keys.size());
        }
        candidates.add(key);
      }
    }
    if (candidates == null) {
      return null;
    }
    if (closed.get()) {
      for (String key : candidates) {
        flights.put(key, CLOSED);
      }
      return null;
    }

    CircuitBreaker breaker = breakerRegistry.breakerForShard(shard);
    long stamp = breaker.tryAcquireStamp();
    if (stamp == CircuitBreaker.STAMP_REJECTED) {
      for (String key : candidates) {
        flights.put(key, DENIED);
      }
      return null;
    }

    BatchExecution batch;
    try {
      batch = new BatchExecution(breaker, stamp, candidates.size());
    } catch (RuntimeException | Error e) {
      breaker.onAbandoned(stamp);
      throw e;
    }
    try {
      for (String key : candidates) {
        InFlight candidate = InFlight.forBatch(batch);
        InFlight existing = inFlightLoads.asMap().putIfAbsent(key, candidate);
        if (existing == null) {
          try {
            batch.elected.put(key, candidate);
          } catch (RuntimeException | Error e) {
            // A flight the table can see but the batch cannot is invisible to every sweep: retire
            // and fail it here, before the electing thread rethrows.
            inFlightLoads.asMap().remove(key, candidate);
            candidate.completeExceptionally(e);
            throw e;
          }
          flights.put(key, candidate);
        } else {
          if (existing.isRunningOnCurrentThread()) {
            throw reentrantLoad(key);
          }
          flights.put(key, existing);
        }
      }
    } catch (RuntimeException | Error e) {
      abandonBatch(batch, e);
      throw e;
    }
    if (batch.elected.isEmpty()) {
      tryAbandonBreaker(batch.token);
      return null;
    }
    if (closed.get()) {
      // close() swept the table while this thread was inserting: the keys it saw are already
      // failed, the tail is this thread's to retire.
      abandonBatch(batch, new RejectedExecutionException("SingleFlight closed"));
      for (String key : batch.elected.keySet()) {
        flights.put(key, CLOSED);
      }
      return null;
    }
    return batch;
  }

  /**
   * Submits an elected batch's source call with the shared interrupting timeout and wires
   * completion settlement, mirroring {@link #submit} boundary for boundary.
   *
   * @param batch        the elected batch
   * @param batchReader  the shard's single source call
   * @param leaderCommit per-key commit of a loaded value
   * @param <T>          the value type
   */
  @SuppressWarnings("unchecked")
  private <T> void submitBatch(
    BatchExecution batch,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    if (closed.get() || batch.token.isSettled()) {
      abandonBatch(batch, new RejectedExecutionException("SingleFlight closed"));
      return;
    }
    try {
      CompletableFuture<Object> submitted = submitReader(batch.token, () ->
        batch.token.isSettled() ? null : executeBatchTask(batch, batchReader)
      );
      // Recorded before the settlement hook, so abandonBatch can cancel a source call already
      // queued for the executor.
      batch.token.attachTask(submitted);
      var unused = submitted.whenComplete((result, error) ->
        finishBatchQuietly(batch, (Map<String, T>) result, error, leaderCommit)
      );
    } catch (RuntimeException | Error e) {
      abandonBatch(batch, e);
      if (e instanceof RejectedExecutionException) {
        return;
      }
      throw e;
    }
    if (closed.get()) {
      abandonBatch(batch, new RejectedExecutionException("SingleFlight closed"));
    }
  }

  /**
   * Runs an elected batch's source call on the calling thread, then settles it. A fatal failure is
   * settled first and rethrown afterwards, so the caller stops dispatching further shards without
   * stranding this shard's followers.
   *
   * @param batch        the elected batch
   * @param batchReader  the shard's single source call
   * @param leaderCommit per-key commit of a loaded value
   * @param <T>          the value type
   */
  private <T> void runInlineBatch(
    BatchExecution batch,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    if (closed.get() || batch.token.isSettled()) {
      abandonBatch(batch, new RejectedExecutionException("SingleFlight closed"));
      return;
    }
    Map<String, T> loaded;
    try {
      loaded = executeBatchTask(batch, batchReader);
    } catch (Throwable t) {
      if (causeOf(t) instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      Error fatal = finishBatch(batch, null, t, leaderCommit);
      // Rethrow a calling-thread Error even if a racing close() already won batch.token.trySettle()
      // and made finishBatch return null.
      if (t instanceof Error err) {
        throw err;
      }
      if (fatal != null) {
        throw fatal;
      }
      return;
    }
    Error fatal = finishBatch(batch, loaded, null, leaderCommit);
    if (fatal != null) {
      throw fatal;
    }
  }

  /**
   * Executes one shard's source call and copies the answer down to the keys this batch elected.
   *
   * <p>The copy reads only the requested keys, so a caller returning a wide backing map never writes
   * unrelated keys, and it holds the only {@code get} calls on that map — a custom map that throws
   * there fails the shard as a reader failure instead of surfacing as a commit failure on an
   * arbitrary key.
   *
   * @param batch       the elected batch
   * @param batchReader the shard's single source call
   * @param <T>         the value type
   * @return the requested keys that carried a non-null value
   */
  private <T> Map<String, T> executeBatchTask(
    BatchExecution batch,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader
  ) {
    runningLoads.incrementAndGet();
    batch.token.runningThreadId = Thread.currentThread().getId();
    try {
      Set<String> requested = Collections.unmodifiableSet(batch.elected.keySet());
      return snapshotBatchResult(requested, batchReader.apply(requested));
    } catch (Throwable t) {
      if (t instanceof Error err) {
        throw err;
      }
      throw new ReaderFailure(t);
    } finally {
      batch.token.runningThreadId = 0L;
      runningLoads.decrementAndGet();
    }
  }

  /** Settles a batch when callers observe per-key outcomes through the shared futures. */
  @SuppressWarnings("ThrowableNotThrown")
  private <T> void finishBatchQuietly(
    BatchExecution batch,
    @Nullable Map<String, T> loaded,
    @Nullable Throwable error,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    finishBatch(batch, loaded, error, leaderCommit);
  }

  /**
   * The batch's single settlement point: breaker verdict, per-key commit, flight completion and the
   * coordinator token, all after one thread claimed the token's settlement bit.
   *
   * <p>Normal completion and the interrupting timeout both arrive here — the first on the worker
   * thread, the second on {@link #settlementExecutor} — so a timeout that lands while a leader is
   * still in I/O wins the bit and the late return commits nothing.
   *
   * <p>A commit failure is per key: the flight fails, the remaining keys still commit, and the
   * breaker keeps the {@code onSuccess} it already recorded, exactly as {@link #finishFlight}
   * separates the source outcome from a local commit failure.
   *
   * @param batch        the batch being settled
   * @param loaded       the requested keys that carried a value, or {@code null} on failure
   * @param error        the execution error or timeout, or {@code null} on success
   * @param leaderCommit per-key commit of a loaded value
   * @param <T>          the value type
   * @return the fatal {@link Error} a caller-affine batch must rethrow, or {@code null}
   */
  private <T> @Nullable Error finishBatch(
    BatchExecution batch,
    @Nullable Map<String, T> loaded,
    @Nullable Throwable error,
    BiConsumer<String, ? super T> leaderCommit
  ) {
    releasePending(batch.token);
    if (!batch.token.trySettle()) {
      return null;
    }

    if (error != null) {
      Throwable failure = unwrapTransport(error);
      boolean warnable = settleFailureOnBreaker(batch.token, failure);
      boolean retired = retireAndFailEntries(batch, error);
      batch.token.complete(null);
      if (retired && warnable) {
        log.warn("singleflight batch join failed: size={}", batch.elected.size(), error);
      }
      return failure instanceof Error fatal ? fatal : null;
    }

    CircuitBreaker breaker = batch.token.breaker();
    if (breaker != null) {
      // Settle before the commit so a local admission or TTL failure never masquerades as a
      // downstream data-source failure for the same stamp.
      breaker.onSuccess(batch.token.stamp());
    }
    Error fatal = null;
    batch.token.runningThreadId = Thread.currentThread().getId();
    try {
      for (Map.Entry<String, InFlight> entry : batch.elected.entrySet()) {
        String key = entry.getKey();
        InFlight flight = entry.getValue();
        T value = loaded != null ? loaded.get(key) : null;
        Throwable commitError = null;
        if (fatal == null && value != null && !flight.isInvalidated()) {
          try {
            leaderCommit.accept(key, value);
          } catch (Throwable t) {
            if (t instanceof Error err) {
              commitError = err;
              fatal = err;
            } else {
              commitError = new ReaderFailure(t);
            }
          }
        }
        boolean retired = inFlightLoads.asMap().remove(key, flight);
        if (commitError != null) {
          flight.completeExceptionally(commitError);
          if (retired && !(commitError instanceof Error)) {
            log.warn("singleflight batch commit failed: key={}", key, commitError);
          }
        } else if (fatal != null) {
          // The shard stopped committing after a fatal failure: report "unknown", never "empty".
          flight.completeExceptionally(fatal);
        } else {
          flight.complete(value);
        }
      }
    } catch (Throwable unexpected) {
      // Invariant 6: never escape from finishBatch or leave tail flights unsettled.
      retireAndFailEntries(batch, unexpected);
      if (unexpected instanceof Error err && fatal == null) {
        fatal = err;
      }
    } finally {
      batch.token.runningThreadId = 0L;
      batch.token.complete(null);
    }
    return fatal;
  }

  /**
   * Retires an elected batch that will never run: releases the probe at most once, removes and
   * fails every elected flight unconditionally, cancels the submitted task, and completes the
   * token last.
   *
   * <p>The sweep is deliberately not gated on {@link InFlight#trySettle()}. A batch abandoned
   * after {@code close()} already won the bit still has to retire the keys it inserted after
   * close()'s snapshot — that is the only path that will ever see them.
   *
   * @param batch the batch being abandoned
   * @param cause the failure to propagate to joined waiters
   */
  private void abandonBatch(BatchExecution batch, Throwable cause) {
    releasePending(batch.token);
    tryAbandonBreaker(batch.token);
    retireAndFailEntries(batch, cause);
    batch.token.cancelTask();
    batch.token.complete(null);
  }

  /**
   * Removes every elected flight from the table and completes it exceptionally. Idempotent, so the
   * close sweep and an abandoning elector can overlap without double-failing a waiter.
   *
   * @param batch the batch whose flights are retired
   * @param cause the failure to propagate
   * @return whether any flight was still resident in the table
   */
  private boolean retireAndFailEntries(BatchExecution batch, Throwable cause) {
    boolean retired = false;
    for (Map.Entry<String, InFlight> entry : batch.elected.entrySet()) {
      retired |= inFlightLoads.asMap().remove(entry.getKey(), entry.getValue());
      entry.getValue().completeExceptionally(cause);
    }
    return retired;
  }

  /**
   * Runs one shard's source call on the calling thread for a transaction-isolated batch, with the
   * same single breaker settlement {@link #loadIsolated} performs.
   *
   * @param shard       the breaker shard these keys share
   * @param keys        the distinct keys of this shard
   * @param batchReader the shard's single source call
   * @param outcomes    accumulator receiving one outcome per key
   * @param <T>         the value type
   */
  private <T> void settleIsolatedShard(
    String shard,
    Collection<String> keys,
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader,
    Map<String, LoaderOutcome<T>> outcomes
  ) {
    if (closed.get()) {
      for (String key : keys) {
        outcomes.put(key, LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_EXECUTOR));
      }
      return;
    }
    CircuitBreaker breaker = breakerRegistry.breakerForShard(shard);
    long stamp = breaker.tryAcquireStamp();
    if (stamp == CircuitBreaker.STAMP_REJECTED) {
      for (String key : keys) {
        outcomes.put(key, LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_BREAKER));
      }
      return;
    }

    runningLoads.incrementAndGet();
    boolean settled = false;
    try {
      Set<String> requested =
        keys.size() == 1 ? Set.of(keys.iterator().next()) : Collections.unmodifiableSet(new LinkedHashSet<>(keys));
      // Snapshot before settling the breaker: a custom map whose get() throws is a source failure,
      // matching executeBatchTask.
      Map<String, T> loaded = snapshotBatchResult(requested, batchReader.apply(requested));
      settled = true;
      breaker.onSuccess(stamp);
      for (String key : keys) {
        outcomes.put(key, LoaderOutcome.ofNullable(loaded.get(key)));
      }
    } catch (Throwable t) {
      Throwable cause = causeOf(t);
      if (!settled) {
        breaker.onFailure(cause, stamp);
      }
      if (t instanceof Error err) {
        throw err;
      }
      if (cause instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      for (String key : keys) {
        outcomes.put(key, LoaderOutcome.failed(cause));
      }
    } finally {
      runningLoads.decrementAndGet();
    }
  }

  /**
   * Copies only the requested keys carrying non-null values out of a source's raw map.
   */
  private static <T> Map<String, T> snapshotBatchResult(Set<String> requested, @Nullable Map<String, T> raw) {
    if (raw == null || raw.isEmpty()) {
      return Map.of();
    }
    Map<String, T> snapshot = new HashMap<>(CollectionSizing.capacity(Math.min(requested.size(), raw.size())));
    for (String key : requested) {
      T value = raw.get(key);
      if (value != null) {
        snapshot.put(key, value);
      }
    }
    return snapshot;
  }

  /**
   * Decrements {@link #pendingLoads} at most once if {@code flight} claimed a backlog slot.
   *
   * @param flight the flight whose backlog slot should be released
   */
  private void releasePending(InFlight flight) {
    if (flight.tryReleasePending()) {
      pendingLoads.decrementAndGet();
    }
  }

  /**
   * Joins a flight interruptibly and translates its outcome into a {@link LoaderOutcome}.
   *
   * @param key    the business key
   * @param flight the flight or sentinel to join
   * @param <T>    the value type
   * @return the classified {@link LoaderOutcome}
   * @throws IllegalStateException if the calling thread is already executing this key's leader task
   */
  @SuppressWarnings("unchecked")
  private <T> LoaderOutcome<T> settle(String key, InFlight flight) {
    if (isSentinel(flight)) {
      return suppressedOutcome(key, flight);
    }
    if (flight.isRunningOnCurrentThread()) {
      throw reentrantLoad(key);
    }
    try {
      T result = (T) flight.get();
      return LoaderOutcome.ofNullable(result);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return LoaderOutcome.failed(e);
    } catch (ExecutionException | CancellationException e) {
      return failureOutcome(e);
    }
  }

  /**
   * Translates a flight into a non-blocking {@link CompletableFuture} of {@link LoaderOutcome}.
   *
   * @param key    the business key
   * @param flight the flight or sentinel to observe
   * @param <T>    the value type
   * @return a future completing with the classified {@link LoaderOutcome}
   * @throws IllegalStateException if the calling thread is already executing this key's leader task
   */
  @SuppressWarnings("unchecked")
  private <T> CompletableFuture<LoaderOutcome<T>> settleAsync(String key, InFlight flight) {
    if (isSentinel(flight)) {
      return CompletableFuture.completedFuture(suppressedOutcome(key, flight));
    }
    if (flight.isRunningOnCurrentThread()) {
      throw reentrantLoad(key);
    }
    return flight.handle((result, error) ->
      error != null ? failureOutcome(error) : LoaderOutcome.ofNullable((T) result)
    );
  }

  /**
   * Maps a sentinel flight ({@link #DENIED}, {@link #REJECTED}, or {@link #CLOSED}) to its
   * corresponding suppressed {@link LoaderOutcome}.
   *
   * @param key    the business key
   * @param flight the sentinel flight
   * @param <T>    the value type
   * @return the suppressed {@link LoaderOutcome}
   */
  private <T> LoaderOutcome<T> suppressedOutcome(String key, InFlight flight) {
    if (flight == DENIED) {
      log.debug("CB open, skip load for key={}", key);
      return LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_BREAKER);
    }
    if (flight == CLOSED) {
      log.debug("SingleFlight closed, skip load for key={}", key);
    } else {
      log.debug("SingleFlight executor rejected load, key={}", key);
    }
    return LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_EXECUTOR);
  }

  /**
   * Classifies a failed flight into either a coordinator suppression
   * ({@link LoadStatus#SUPPRESSED_EXECUTOR} / {@link LoadStatus#SUPPRESSED_TIMEOUT}) or a
   * {@link LoadStatus#FAILED} outcome wrapping the underlying reader cause.
   *
   * @param error the exception carried by the failed flight
   * @param <T>   the value type
   * @return the classified {@link LoaderOutcome}
   */
  private <T> LoaderOutcome<T> failureOutcome(Throwable error) {
    Throwable failure = unwrapTransport(error);
    if (failure instanceof ReaderFailure readerFailure) {
      return LoaderOutcome.failed(causeOf(readerFailure));
    }
    if (failure instanceof RejectedExecutionException) {
      return LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_EXECUTOR);
    }
    return failure instanceof TimeoutException
      ? LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_TIMEOUT)
      : LoaderOutcome.failed(causeOf(failure));
  }

  /**
   * Returns whether {@code flight} is one of the static suppression sentinels.
   *
   * @param flight the flight reference to test
   * @return {@code true} if {@code flight} is {@link #DENIED}, {@link #REJECTED}, or {@link #CLOSED}
   */
  private static boolean isSentinel(InFlight flight) {
    return flight == DENIED || flight == REJECTED || flight == CLOSED;
  }

  /**
   * Unwraps transport envelopes ({@link CompletionException}, {@link ExecutionException}) down to
   * the first failure that is not an envelope, stopping at a {@link ReaderFailure} tag.
   *
   * <p>The stop is what keeps classification honest: a coordinator timeout fails bare and is a
   * suppression, while a reader-thrown {@link TimeoutException} arrives wrapped in
   * {@link ReaderFailure} and is a reader failure like any other.
   *
   * @param error the wrapped or bare throwable
   * @return the transport-free failure
   */
  private static Throwable unwrapTransport(Throwable error) {
    Throwable failure = error;
    while ((failure instanceof CompletionException || failure instanceof ExecutionException)) {
      Throwable next = failure.getCause();
      if (next == null) {
        break;
      }
      failure = next;
    }
    return failure;
  }

  /**
   * Unwraps transport envelopes ({@link CompletionException}, {@link ExecutionException}) and
   * {@link ReaderFailure} tags to expose the underlying root cause.
   *
   * @param error the wrapped or bare throwable
   * @return the unwrapped cause
   */
  private static Throwable causeOf(Throwable error) {
    Throwable current = error;
    while (
      (current instanceof CompletionException ||
        current instanceof ExecutionException ||
        current instanceof ReaderFailure) &&
      current.getCause() != null
    ) {
      current = current.getCause();
    }
    return current;
  }

  private static IllegalStateException reentrantLoad(String key) {
    return new IllegalStateException("re-entrant SingleFlight load for key: " + key);
  }

  /**
   * Deduplication entry for one in-flight key, extending {@link CompletableFuture} directly so a
   * cache miss allocates one shared object.
   *
   * <p>Packs the write-path invalidation flag, single-settlement bit, backlog-counted bit, and
   * 61-bit circuit breaker stamp into one {@code long} field manipulated via {@link VarHandle}.
   */
  private static final class InFlight extends CompletableFuture<Object> {

    /** 61-bit mask for circuit breaker probe stamps. */
    private static final long STAMP_MASK = (1L << 61) - 1;

    /** Sign bit flagging a write-path invalidation so {@link #isInvalidated()} is one compare. */
    private static final long BIT_INVALIDATED = 1L << 63;

    /** Single-settlement bit ensuring breaker outcome and leader commit run at most once. */
    private static final long BIT_SETTLED = 1L << 62;

    /** Bit set once {@link #pendingLoads} is incremented and cleared by the sole releaser. */
    private static final long BIT_BACKLOG = 1L << 61;

    private static final VarHandle STATE;

    static {
      try {
        STATE = MethodHandles.lookup().findVarHandle(InFlight.class, "state", long.class);
      } catch (ReflectiveOperationException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    private final @Nullable CircuitBreaker breaker;

    /**
     * The batch this flight belongs to, or {@code null} for a single-key flight and a sentinel.
     * One pointer is the whole cost the single-key hot path pays for batch support.
     */
    private final @Nullable BatchExecution batch;

    /** The submitted executor task, retained so {@link #close()} can cancel a queued load. */
    private volatile @Nullable CompletableFuture<Object> task;

    /** Thread ID currently executing the leader reader for re-entrancy detection, or {@code 0}. */
    private volatile long runningThreadId;

    /** Bit layout: [63]=invalidated | [62]=settled | [61]=backlog | [0..60]=breaker stamp. */
    private volatile long state;

    /**
     * Creates a live flight bound to a circuit breaker and its admitted stamp.
     *
     * @param breaker the owning circuit breaker shard
     * @param stamp   the admitted breaker stamp
     */
    private InFlight(@Nullable CircuitBreaker breaker, long stamp) {
      this(breaker, stamp, null);
    }

    /**
     * Creates a flight that belongs to a batch, or a batch's coordinator token.
     *
     * @param breaker the reserved breaker, or {@code null} for an elected key of a batch
     * @param stamp   the reserved stamp, or {@code 0} for an elected key of a batch
     * @param batch   the owning batch, or {@code null} for a single-key flight
     */
    private InFlight(@Nullable CircuitBreaker breaker, long stamp, @Nullable BatchExecution batch) {
      this.breaker = breaker;
      this.batch = batch;
      this.state = stamp & STAMP_MASK;
    }

    /**
     * Creates a sentinel flight carrying no breaker, running thread, or stamp.
     */
    private InFlight() {
      this(null, 0L, null);
    }

    /**
     * Creates one elected key's flight: it carries no breaker or stamp of its own, because the
     * batch's coordinator token holds the shard's single admission.
     *
     * @param batch the owning batch
     * @return the per-key flight
     */
    private static InFlight forBatch(BatchExecution batch) {
      return new InFlight(null, 0L, batch);
    }

    /**
     * Creates the coordinator token: the batch's one breaker admission, one stamp and one
     * settlement right. It is never inserted into the deduplication table.
     *
     * @param breaker the shard's reserved breaker
     * @param stamp   the shard's admitted stamp
     * @param batch   the batch this token settles
     * @return the coordinator token
     */
    private static InFlight forBatchToken(CircuitBreaker breaker, long stamp, BatchExecution batch) {
      return new InFlight(breaker, stamp, batch);
    }

    /**
     * Records the executor task submitted for this flight so a concurrent {@link #close()} can
     * cancel queued work instead of leaving its waiters blocked.
     *
     * @param submitted the task future returned by the executor submission
     */
    private void attachTask(CompletableFuture<Object> submitted) {
      task = submitted;
    }

    /** Cancels the submitted task if it has not completed yet. */
    private void cancelTask() {
      CompletableFuture<Object> submitted = task;
      if (submitted != null) {
        submitted.cancel(true);
      }
    }

    /**
     * Records that this flight incremented {@link #pendingLoads}. The single bit makes the
     * corresponding decrement idempotent: only the caller that clears the bit during settlement
     * decrements the counter, so racing joiners cannot double-release the same backlog unit.
     */
    private void claimPending() {
      STATE.getAndBitwiseOr(this, BIT_BACKLOG);
    }

    /**
     * Atomically clears the backlog bit at most once.
     *
     * @return {@code true} if this call cleared the bit and must decrement {@link #pendingLoads}
     */
    private boolean tryReleasePending() {
      return ((long) STATE.getAndBitwiseAnd(this, ~BIT_BACKLOG) & BIT_BACKLOG) != 0L;
    }

    /**
     * Returns whether the calling thread is executing this flight — its own reader, or any window
     * of the batch that owns it. A batch key whose sibling is being committed is exactly as
     * unjoinable as a single key reading itself: joining it would block the thread that must
     * complete it.
     *
     * @return {@code true} on a re-entrant call from inside the leader's reader or its batch
     */
    private boolean isRunningOnCurrentThread() {
      long tid = Thread.currentThread().getId();
      return runningThreadId == tid || (batch != null && batch.token.runningThreadId == tid);
    }

    /**
     * Returns the circuit breaker shard bound to this flight, or {@code null} for sentinels.
     *
     * @return the owning circuit breaker, or {@code null}
     */
    private @Nullable CircuitBreaker breaker() {
      return breaker;
    }

    /**
     * Returns the 61-bit circuit breaker admission stamp stored in {@link #state}.
     *
     * @return the breaker stamp
     */
    private long stamp() {
      return state & STAMP_MASK;
    }

    /**
     * Returns whether this flight was marked invalidated by a concurrent write-path clear.
     *
     * @return {@code true} if invalidated
     */
    private boolean isInvalidated() {
      return state < 0L;
    }

    /**
     * Atomically claims the single settlement right for this flight so concurrent timeout and
     * completion paths never double-settle the breaker or commit stale data.
     *
     * @return {@code true} if this caller won the settlement CAS
     */
    private boolean trySettle() {
      return ((long) STATE.getAndBitwiseOr(this, BIT_SETTLED) & BIT_SETTLED) == 0L;
    }

    /**
     * Returns whether a settlement right was already claimed. Cheaper than
     * {@link #isDone()} for the coordinator token, which is completed after its flights rather
     * than before them.
     *
     * @return {@code true} once some path owns this flight's settlement
     */
    private boolean isSettled() {
      return (state & BIT_SETTLED) != 0L;
    }

    /**
     * Permanently flags this flight as invalidated by a write-path operation. The bit is monotonic:
     * once set, the leader's commit and every joiner's settlement observe it and discard the load
     * result, so a write that raced an in-flight read always wins.
     */
    private void markInvalidated() {
      STATE.getAndBitwiseOr(this, BIT_INVALIDATED);
    }
  }

  /**
   * One batch's coordinator: the shard's single breaker admission, the flights it elected, and the
   * one submitted task {@link #close()} must cancel.
   *
   * <p>{@link #elected} is concurrent because the electing thread inserts keys one at a time while
   * a {@code close()} sweep walks the map. The walk may miss a concurrent insert; the inserting
   * thread re-reads {@code closed} after its last insert and retires whatever the sweep missed, so
   * liveness never depends on the walk being complete.
   */
  private static final class BatchExecution {

    /** Elected flights by business key; order is irrelevant because each key settles alone. */
    final Map<String, InFlight> elected;

    /** The batch's one breaker stamp, settlement bit, backlog unit, task handle, and thread guard. */
    final InFlight token;

    BatchExecution(CircuitBreaker breaker, long stamp, int expectedSize) {
      this.elected = new ConcurrentHashMap<>(CollectionSizing.capacity(expectedSize));
      // The token holds this batch before the constructor returns; nothing dereferences it until
      // the batch is published, so the self-reference never escapes under construction.
      this.token = InFlight.forBatchToken(breaker, stamp, this);
    }
  }

  /**
   * Outcome of electing a flight for a key.
   *
   * @param flight the elected or joined flight (or a suppression sentinel)
   * @param leader {@code true} only for the caller that inserted {@code flight}
   */
  private record Election(InFlight flight, boolean leader) {}

  /**
   * Stackless unchecked tag wrapping exceptions thrown by the user reader so join-side
   * classification never confuses a reader-thrown {@link TimeoutException} or
   * {@link RejectedExecutionException} with a coordinator suppression.
   *
   * <p>Extends {@link RuntimeException} rather than {@link CompletionException} so
   * {@link CompletableFuture#get()} preserves the tag inside {@link ExecutionException}.
   */
  private static final class ReaderFailure extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Wraps a reader failure without capturing a redundant stack trace.
     *
     * @param cause the exception thrown by the leader reader
     */
    private ReaderFailure(Throwable cause) {
      super(null, cause, false, false);
    }
  }
}
