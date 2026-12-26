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
package io.github.hyshmily.zeta.cache.cachesupport.loader;

import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.InterruptingAsync;
import java.io.Serial;
import java.util.concurrent.*;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * The one path every background reload goes through: the soft refresh, the hard renewal, the
 * keep-warm renewal and a peer {@code REFRESH} all ask this object to run
 * {@link io.github.hyshmily.zeta.CacheLoader#reload}
 * off the caller's stack.
 *
 * <p><b>Why one path.</b> The three guarantees a background reload needs are only sound together:
 * a <b>budget</b> (a load that never returns must not own a pool thread or a key's reservation
 * forever), an <b>interrupt</b> (the only way to reclaim a wedged source call, and the reason the
 * load pool must be interrupt-owned), and the <b>circuit breaker</b> (once a source is failing, the
 * next reload must not reach it at all). Each caller implementing its own subset is how a hot-key
 * cluster ends up hammering a failing source from the very paths — peer REFRESH and soft refresh —
 * that a foreground read already gave up on.
 *
 * <p><b>Two entry points, one policy.</b> {@link #reload} returns a future completed on the
 * settlement executor, for callers whose settlement runs as a callback; {@link #reloadNow} blocks
 * the calling thread and rethrows, for callers that own an ordered state machine over the load.
 * Both admit through the same breaker shard, run on the same interrupt-owned pool under the same
 * budget, and settle the breaker exactly once.
 *
 * <p><b>Settlement never runs on the JDK timer thread.</b> A timed-out reload publishes on the
 * settlement executor ({@code orTimeout} fires on the single, JVM-global delayer thread), so a
 * settlement that takes a cache bin lock, updates a breaker, logs, or re-arms a scheduler cannot
 * freeze every other timeout in the process.
 *
 * <p>Read-only with respect to the cache: it runs the loader and reports the outcome. Writing the
 * result back — with its version, tombstone and TTL guards — belongs to the caller that owns those
 * invariants.
 */
@Internal
public final class BackgroundReloader {

  private final long timeoutMs;
  private final Executor loadExecutor;
  private final Executor settlementExecutor;
  private final @Nullable CircuitBreakerRegistry breakers;

  /**
   * Creates a reloader.
   *
   * @param loadExecutor       the interrupt-owned pool the loads run on
   * @param settlementExecutor where a timed-out load publishes its outcome; must not be
   *                           {@code loadExecutor}, so a pool full of wedged loads cannot also
   *                           swallow the settlements that release their waiters
   * @param timeoutMs          the execution budget of one load, excluding queue wait
   * @param breakers           the per-prefix breaker shards, or {@code null} to run unguarded
   */
  public BackgroundReloader(
    Executor loadExecutor,
    Executor settlementExecutor,
    long timeoutMs,
    @Nullable CircuitBreakerRegistry breakers
  ) {
    this.loadExecutor = loadExecutor;
    this.settlementExecutor = settlementExecutor;
    this.timeoutMs = timeoutMs;
    this.breakers = breakers;
  }

  /**
   * Returns the execution budget one reload may spend, in milliseconds.
   *
   * @return the configured reload budget
   */
  public long timeoutMs() {
    return timeoutMs;
  }

  /**
   * Returns the circuit-breaker shard owning {@code key}, or
   * {@link CircuitBreakerRegistry#DEFAULT_BUCKET} when no breaker registry is wired.
   *
   * @param key the business key
   * @return the shard name (never {@code null})
   */
  public String shardOf(String key) {
    return breakers == null ? CircuitBreakerRegistry.DEFAULT_BUCKET : breakers.shardOf(key);
  }

  /**
   * Runs one guarded reload asynchronously.
   *
   * <p>The returned future completes on the load thread for a normal outcome and on the settlement
   * executor for a timeout, never on the timer thread. It is the <em>settlement</em> future: the
   * breaker has recorded this load by the time any dependent runs. A denied admission returns an
   * already-failed future with {@link BreakerOpenException} and never touches the source; an
   * executor refusal is thrown synchronously so the caller keeps its own saturation handling.
   *
   * @param key    the business key, used to pick the breaker shard
   * @param reader the loader call, invoked at most once
   * @param <T>    the value type
   * @return the load's future; never {@code null}, and never completes with a bare timeout
   * @throws RejectedExecutionException when the load pool refuses the task
   */
  public <T> CompletableFuture<T> reload(String key, Supplier<? extends T> reader) {
    return reloadAdmitted(key, admit(key), reader);
  }

  /**
   * Runs one guarded batch reload asynchronously under a single admission for {@code shard}.
   *
   * @param shard  the circuit-breaker shard name from {@link #shardOf(String)}
   * @param reader the batch loader call, invoked at most once
   * @param <T>    the result type
   * @return the load's settlement future; never {@code null}
   * @throws RejectedExecutionException when the load pool refuses the task
   */
  public <T> CompletableFuture<T> reloadShard(String shard, Supplier<? extends T> reader) {
    return reloadAdmitted(shard, admitShard(shard), reader);
  }

  private <T> CompletableFuture<T> reloadAdmitted(String target, Admission admission, Supplier<? extends T> reader) {
    if (!admission.admitted()) {
      return CompletableFuture.failedFuture(new BreakerOpenException(target));
    }
    CompletableFuture<T> execution = submit(reader, admission);
    // The returned future is the dependent, not `execution`: dependents run in LIFO order, so a
    // caller attaching to the source would run before this settlement and would observe the
    // breaker state from *before* its own load — a successful HALF_OPEN probe still holding its
    // slot, or a failed probe still admitting traffic. Chaining publishes the settled breaker
    // state before any caller callback observes the same outcome.
    //
    // A cancellation is our own shutdown cancelling the task, never a source outcome: the
    // execution future completes exceptionally with it before the reader runs. Settling it as a
    // failure would charge the outage of a pool going down to the backend, exactly as the blocking
    // entry point already avoids.
    return execution.whenComplete((value, failure) -> {
      Throwable cause = failure;
      while (cause instanceof CompletionException && cause.getCause() != null) {
        cause = cause.getCause();
      }
      if (cause instanceof CancellationException) {
        admission.abandoned();
      } else {
        admission.settle(cause);
      }
    });
  }

  /**
   * Runs one guarded reload on the load pool and waits for it on the calling thread.
   *
   * <p>The wait is bounded by the load's own budget: a timed-out execution future is completed by
   * the timer even when the supplier ignores its interrupt, so this method cannot wait past
   * {@code timeoutMs} plus the settlement hand-off.
   *
   * <p><b>The wait honours an interrupt.</b> This runs on a caller platform thread (the peer
   * {@code REFRESH} pool), and shutdown interrupts those threads before the pool goes down. A wait
   * that ignored the flag would hold the thread for the whole budget — a wedged source keeps the
   * permit, the thread and the shutdown pending — so an interrupt cancels the execution, releases
   * the probe slot and surfaces as a load failure. The cancelled load records no outcome:
   * abandoning is what keeps our own shutdown from tripping a breaker against the source.
   *
   * @param key    the business key, used to pick the breaker shard
   * @param reader the loader call, invoked at most once
   * @param <T>    the value type
   * @return the loaded value, which may be {@code null}
   * @throws BreakerOpenException       when the key's breaker denied admission; no load was made
   * @throws ReloadTimeoutException     when the load outlived its budget
   * @throws RejectedExecutionException when the load pool refused the task
   */
  public <T> @Nullable T reloadNow(String key, Supplier<? extends T> reader) {
    // A caller that is already interrupted can never finish its wait, so it must not spend a probe
    // slot or a pool task first: the submission would be cancelled at `get()` and the whole
    // admission cycle would be paid for a load that could not run.
    if (Thread.currentThread().isInterrupted()) {
      throw asReloadFailure(key, new InterruptedException("reload caller already interrupted"));
    }
    Admission admission = admit(key);
    if (!admission.admitted()) {
      throw new BreakerOpenException(key);
    }
    CompletableFuture<T> execution = submit(reader, admission);
    T value;
    try {
      value = execution.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      execution.cancel(true);
      admission.abandoned();
      throw asReloadFailure(key, e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause() == null ? e : e.getCause();
      admission.settle(cause);
      if (cause instanceof Error error) {
        throw error;
      }
      throw asReloadFailure(key, cause);
    } catch (CancellationException e) {
      // A cancelled execution never reached the source: charging it as a failure would punish a
      // breaker for our own shutdown.
      admission.abandoned();
      throw asReloadFailure(key, e);
    }
    admission.settle(null);
    return value;
  }

  /**
   * Submits {@code reader} to {@link #loadExecutor} under {@link #timeoutMs}, releasing the
   * admitted breaker stamp if submission itself fails.
   *
   * @param reader    the loader call
   * @param admission the active breaker admission
   * @param <T>       the value type
   * @return the underlying execution future
   */
  private <T> CompletableFuture<T> submit(Supplier<? extends T> reader, Admission admission) {
    try {
      return InterruptingAsync.supplyAsync(reader, loadExecutor, timeoutMs, TimeUnit.MILLISECONDS, settlementExecutor);
    } catch (RuntimeException | Error e) {
      admission.abandoned();
      throw e;
    }
  }

  /**
   * Admits one load through the key's breaker shard.
   *
   * @param key the business key
   * @return the admission, which the caller must settle or abandon exactly once
   */
  private Admission admit(String key) {
    return admitBreaker(breakers == null ? null : breakers.breakerFor(key));
  }

  private Admission admitShard(String shard) {
    return admitBreaker(breakers == null ? null : breakers.breakerForShard(shard));
  }

  private static Admission admitBreaker(@Nullable CircuitBreaker breaker) {
    long stamp = breaker == null ? CircuitBreaker.STAMP_DISABLED : breaker.tryAcquireStamp();
    return new Admission(breaker, stamp);
  }

  /**
   * Classifies a failed execution into the type the callers act on: a budget overrun, a refused
   * submission, or the loader's own failure.
   *
   * @param key   the key whose reload failed
   * @param cause the failure the execution future carried
   * @return the unchecked failure to propagate
   */
  private RuntimeException asReloadFailure(String key, Throwable cause) {
    if (cause instanceof TimeoutException) {
      return new ReloadTimeoutException(key, timeoutMs);
    }
    if (cause instanceof RuntimeException runtime) {
      return runtime;
    }
    return new ReloadFailureException(key, cause);
  }

  /**
   * One admitted load's breaker stamp. Exactly one terminal call — {@link #settle} or
   * {@link #abandoned} — reaches the breaker.
   */
  private static final class Admission {

    private final @Nullable CircuitBreaker breaker;
    private final long stamp;

    private Admission(@Nullable CircuitBreaker breaker, long stamp) {
      this.breaker = breaker;
      this.stamp = stamp;
    }

    /** @return whether this load may run */
    private boolean admitted() {
      return stamp != CircuitBreaker.STAMP_REJECTED;
    }

    /** Records the outcome; a timeout is a source failure like any other. */
    private void settle(@Nullable Throwable failure) {
      if (breaker == null) {
        return;
      }
      if (failure == null) {
        breaker.onSuccess(stamp);
      } else {
        breaker.onFailure(failure, stamp);
      }
    }

    /** Releases a probe slot for a load that never ran, without recording an outcome. */
    private void abandoned() {
      if (breaker != null) {
        breaker.onAbandoned(stamp);
      }
    }
  }

  /**
   * A reload the key's circuit breaker refused: the source was not called at all. Callers degrade
   * it like a load failure, but it is not one — reporting it as a source error would charge the
   * breaker twice for the outage that opened it.
   */
  public static final class BreakerOpenException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * @param key the key whose breaker is open
     */
    public BreakerOpenException(String key) {
      super("circuit breaker is open for key: " + key, null, false, false);
    }
  }

  /**
   * A reload that outlived its budget. Thrown by {@link #reloadNow} instead of the checked
   * {@link TimeoutException} the execution future carries, because every caller degrades it to a
   * local invalidation rather than propagating it.
   */
  public static final class ReloadTimeoutException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final transient String key;

    /**
     * @param key       the key that timed out
     * @param timeoutMs the budget it exceeded
     */
    public ReloadTimeoutException(String key, long timeoutMs) {
      // A degradation signal the caller converts into a local invalidation, never an API error: a
      // timeout storm would otherwise pay a full stack capture per key, for a trace nobody reads.
      super("background reload exceeded its " + timeoutMs + "ms budget for key: " + key, null, false, false);
      this.key = key;
    }

    /** @return the key whose reload timed out */
    public String key() {
      return key;
    }
  }

  /**
   * A reload failure that is not a plain runtime exception — the loader threw a checked exception
   * through an unchecked bridge, which a caller cannot rethrow as-is.
   */
  public static final class ReloadFailureException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * @param key   the key whose reload failed
     * @param cause the loader failure
     */
    public ReloadFailureException(String key, Throwable cause) {
      super("background reload failed for key: " + key, cause);
    }
  }
}
