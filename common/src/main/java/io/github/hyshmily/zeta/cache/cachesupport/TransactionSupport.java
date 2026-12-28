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
package io.github.hyshmily.zeta.cache.cachesupport;

import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.util.Internal;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Runs cache write-path tasks at the right Spring transaction boundary.
 * <p>
 * Within a transaction the task is deferred to {@code afterCommit} and runs
 * <i>synchronously on the committing thread</i>; outside one it executes
 * inline on the caller's thread ({@link #run(boolean, Runnable)}). The deferred
 * task itself has no executor-backed async path: the version bump and the L1
 * apply run on the committing thread, so their order is a property of the call
 * site rather than of executor scheduling (design decisions: invalidation).
 *
 * <p>The deferral preserves commit order for a single transaction's own
 * deferred work: a key's write-through is version-bumped and applied only
 * after its transaction commits, so it can never precede the commit that
 * produced it. Two transactions committing concurrently run their afterCommit
 * hooks on different threads with no mutual exclusion — their version INCR and
 * L1 applies DO interleave. What makes that safe is the {@code VersionGuard}
 * skip inside the putThrough L1 apply: a losing (older-version) write never
 * overwrites a newer entry. Keep this in mind when estimating request tail
 * latency: within a transaction the deferred work (reader, version bump, L1
 * apply, broadcast submission) is paid by the committing thread before the hook
 * returns.
 *
 * <p><b>Failure propagation.</b> A task that fails inside the {@code afterCommit}
 * hook is rethrown to the committing caller, because a silently skipped cache
 * update after a committed write is worse than a loud commit-path error — the
 * transaction is already committed either way. Outside a transaction the
 * failure propagates directly to the caller.
 *
 * <p><b>Rollback behavior:</b> Deferred actions registered via
 * {@code run} are NOT executed if the surrounding
 * transaction rolls back. This is standard Spring
 * {@code TransactionSynchronization.afterCommit()} behavior.
 * Callers using {@code invalidate()} with {@code immediate = false} inside a
 * transaction that may roll back should be aware that the invalidation is
 * dropped on rollback, whether or not it broadcasts; {@code immediate = true}
 * runs on the calling thread before the transaction settles. For critical
 * invalidations, register an {@code afterCompletion} callback manually.
 *
 * <p><b>A cache write issued from a sibling {@code afterCompletion} is too late.</b>
 * Spring snapshots the synchronization list before it invokes {@code afterCommit}, and it
 * clears the list before it invokes {@code afterCompletion}. A write deferred from inside
 * another synchronization's {@code afterCommit} is therefore missed by that phase and runs
 * from {@code afterCompletion(STATUS_COMMITTED)} instead (see
 * {@code SpringTxBridge#registerAfterCommit}); one registered from inside {@code afterCompletion}
 * is never visited at all, so such a hook must run the operation immediately
 * ({@code InvalidatePolicy.immediate(Scope.BOTH)} for an invalidation) or after the
 * transaction has fully completed.
 *
 * <p><b>spring-tx is optional.</b> This class is on the L1 write path of every deployment, while
 * {@code spring-tx} is an optional dependency: a gateway or a plain HTTP/Redis service that joins
 * no transaction must still be able to {@code put}/{@code invalidate}. Every reference to
 * {@code org.springframework.transaction.*} therefore lives in {@link SpringTxBridge}, which is
 * instantiated only after that package is proven present. Without it the policy degrades to
 * {@link InlineBridge}: no deferral and no isolation, because there is no transaction to defer to.
 */
@Internal
public final class TransactionSupport {

  /** The single transaction-boundary policy this facade delegates to. */
  private static final Bridge BRIDGE = createBridge();

  /**
   * Utility class — no instantiation.
   */
  private TransactionSupport() {}

  /**
   * Whether a write-path task must wait for {@code afterCommit}: the transaction is
   * active and the caller did not request an immediate run. This is the single owner
   * of that decision for both {@link #run} and the clear paths.
   *
   * @param immediate {@code true} runs on the calling thread even inside a transaction
   * @return {@code true} when the task belongs in {@code afterCommit}
   */
  public static boolean isDeferred(boolean immediate) {
    return BRIDGE.isDeferred(immediate);
  }

  /**
   * Whether a real read-write Spring transaction is active on the current thread, excluding work
   * already executing inside an {@code afterCommit} callback.
   *
   * <p>A read performed inside one may observe that transaction's own uncommitted writes, so its
   * loaded value must not be shared with a concurrent follower or stored in L1.
   *
   * @return {@code true} only when an actual transaction is active and not marked read-only
   */
  public static boolean isReadWriteTransactionActive() {
    return BRIDGE.isReadWriteTransactionActive();
  }

  /**
   * Run a write-path task at the right boundary: inline when {@code immediate} is set or no
   * transaction is active, otherwise from {@code afterCommit} on the committing thread.
   *
   * <p>Delegates the deferral decision to {@link #isDeferred(boolean)}; call sites pass their
   * {@code immediate} flag instead of testing the transaction state themselves. Used by the
   * {@link HotKeyCache} write paths ({@code putThrough}, {@code putLocal}, {@code refresh},
   * {@code invalidate}) so version allocation and the L1 apply share the commit boundary
   * (design decisions: invalidation).
   *
   * @param immediate {@code true} runs on the calling thread even inside a transaction
   * @param task      the task to execute
   */
  public static void run(boolean immediate, Runnable task) {
    BRIDGE.run(immediate, task);
  }

  /**
   * Resolves the policy once, at class initialization.
   *
   * <p>{@code Class.forName} with {@code initialize = false} is the cheapest probe that does not
   * link the probed class, and passing this class's own loader keeps the answer consistent with
   * the loader that must link {@link SpringTxBridge}. A {@link LinkageError} is caught alongside
   * the absence: a partially resolvable spring-tx (a broken jar, a shaded copy without its
   * dependencies) must degrade like an absent one rather than fail the first cache write.
   *
   * @return the Spring bridge when spring-tx is present, otherwise the inline fallback
   */
  private static Bridge createBridge() {
    try {
      Class.forName(
        "org.springframework.transaction.support.TransactionSynchronizationManager",
        false,
        TransactionSupport.class.getClassLoader()
      );
      return new SpringTxBridge();
    } catch (ClassNotFoundException | LinkageError absent) {
      return InlineBridge.INSTANCE;
    }
  }

  /**
   * The transaction-boundary policy every public method delegates to. Implementations own the
   * whole decision — deferral, isolation and execution — so the facade holds no transaction state
   * of its own and stays loadable without spring-tx.
   */
  private interface Bridge {
    /**
     * @param immediate the caller's immediate flag
     * @return whether the task belongs in {@code afterCommit}
     */
    boolean isDeferred(boolean immediate);

    /** @return whether an actual read-write transaction is in scope that is not yet committed */
    boolean isReadWriteTransactionActive();

    /**
     * @param immediate the caller's immediate flag
     * @param task      the task to execute
     */
    void run(boolean immediate, Runnable task);
  }

  /**
   * The no-transaction policy: spring-tx is absent, so no transaction boundary exists to defer to.
   * Every task runs on the caller's thread and every read is treated as committed data — the same
   * answers a transaction-free deployment gets from {@link SpringTxBridge}.
   */
  private static final class InlineBridge implements Bridge {

    static final InlineBridge INSTANCE = new InlineBridge();

    @Override
    public boolean isDeferred(boolean immediate) {
      return false;
    }

    @Override
    public boolean isReadWriteTransactionActive() {
      return false;
    }

    @Override
    public void run(boolean immediate, Runnable task) {
      task.run();
    }
  }

  /**
   * The Spring policy. Every {@code org.springframework.transaction.*} reference in this class lives
   * here and only method bodies touch those types, so the class links without spring-tx: it is
   * instantiated only after {@link #createBridge()} proved the package present.
   */
  private static final class SpringTxBridge implements Bridge {

    /**
     * Number of threads currently inside an {@code afterCommit} / {@code afterCompletion} callback;
     * lets the common path skip {@link #runningCallbacks} with one volatile read.
     */
    private final AtomicInteger activeCallbacks = new AtomicInteger();

    /**
     * The synchronization whose {@code afterCommit} / {@code afterCompletion} callback this thread
     * is running, or {@code null} outside one. Held as {@link Object} on purpose: a field of a
     * spring-tx type would make this class's own layout depend on the optional artifact.
     *
     * <p>Recording the instance rather than a depth counter is what separates "the transaction whose
     * afterCommit is running" from "a new transaction started from inside it": a {@code REQUIRES_NEW}
     * call suspends this transaction's synchronization list and installs its own, so the recorded
     * instance is no longer part of the current thread's list and deferral applies to the new
     * transaction again. Guarded by {@link #activeCallbacks}.
     */
    private final ConcurrentHashMap<Thread, Object> runningCallbacks = new ConcurrentHashMap<>();

    @Override
    public boolean isDeferred(boolean immediate) {
      return !immediate && isTransactionActive();
    }

    @Override
    public boolean isReadWriteTransactionActive() {
      return (
        TransactionSynchronizationManager.isActualTransactionActive() &&
        !TransactionSynchronizationManager.isCurrentTransactionReadOnly() &&
        !isInOwnCallbackWork()
      );
    }

    @Override
    public void run(boolean immediate, Runnable task) {
      if (isDeferred(immediate)) {
        registerAfterCommit(task);
      } else {
        task.run();
      }
    }

    /**
     * Whether a real Spring transaction is active on the current thread and the caller is not already
     * inside one of this class's {@code afterCommit} callbacks.
     *
     * <p>Write paths consult this to decide version-allocation timing: inside a transaction the
     * version bump must wait for {@code afterCommit} (registration order = version order),
     * otherwise an uncommitted bump leaks on rollback and a same-transaction put-then-invalidate
     * inverts versions. {@link TransactionSynchronizationManager#isSynchronizationActive()} alone is
     * not evidence of a transaction: under the default {@code SYNCHRONIZATION_ALWAYS} strategy a
     * {@code SUPPORTS}/{@code NOT_SUPPORTED}/{@code NEVER} call with no outer transaction still
     * initializes a synchronization while the data source runs in auto-commit, and deferring there
     * drops the write entirely when the method later throws.
     *
     * <p>Requiring an active synchronization is also what keeps a task out of the two callback
     * phases that can no longer register: {@code afterCompletion} runs after Spring cleared the
     * list, and a {@code REQUIRES_NEW} with {@code SYNCHRONIZATION_NEVER} never had one. Both run
     * inline, and neither can be handed a callback the commit would still visit.
     *
     * @return {@code true} when deferred work would run in {@code afterCommit} of a real transaction
     */
    private boolean isTransactionActive() {
      return (
        TransactionSynchronizationManager.isSynchronizationActive() &&
        TransactionSynchronizationManager.isActualTransactionActive() &&
        !isInOwnCallbackWork()
      );
    }

    /**
     * Whether this thread is still executing the after-commit work of the transaction it is bound
     * to, as opposed to work belonging to a transaction nested inside that work.
     *
     * <p>The list check is the discriminator: a suspended-and-replaced list does not contain the
     * recorded synchronization, while the same transaction's list always does. A nested
     * {@code REQUIRES_NEW} that keeps synchronizations installs its own list, and one that runs
     * {@code SYNCHRONIZATION_NEVER} installs none — neither list contains this callback's
     * synchronization, so both are correctly seen as a different transaction scope.
     *
     * <p>An absent list after {@code afterCompletion} cleared it is deliberately <b>not</b> treated
     * as "this callback's transaction": the committed transaction is over, and the only transaction
     * that can be in scope there is one a hook started. Resolving that ambiguity toward "a real
     * transaction" keeps a read from that hook out of L1 and off the follower path (design
     * decisions: write path).
     *
     * @return {@code true} when the transaction in scope is provably the one whose callback runs
     */
    private boolean isInOwnCallbackWork() {
      if (activeCallbacks.get() == 0) {
        return false;
      }
      Object callback = runningCallbacks.get(Thread.currentThread());
      return (
        callback != null &&
        TransactionSynchronizationManager.isSynchronizationActive() &&
        TransactionSynchronizationManager.getSynchronizations().contains((TransactionSynchronization) callback)
      );
    }

    /**
     * Registers the task on the current transaction's afterCommit hook. The caller
     * has already established that a synchronization is active.
     *
     * <p>A task registered by another synchronization's {@code afterCommit} callback is absent from
     * the snapshot Spring is already iterating. Its own {@code afterCommit} is therefore skipped, so
     * it runs from {@code afterCompletion} when the transaction committed instead of being silently
     * discarded at cleanup.
     *
     * @param task the task to run after commit
     */
    private void registerAfterCommit(Runnable task) {
      TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
          private boolean ran;

          @Override
          public void afterCommit() {
            ran = true;
            // The committing thread runs one deferred task; a failure reaches the commit caller
            // as a transaction-system error instead of being silently skipped.
            runInCallback(this, task);
          }

          @Override
          public void afterCompletion(int status) {
            if (!ran && status == STATUS_COMMITTED) {
              ran = true;
              runInCallback(this, task);
            }
          }
        }
      );
    }

    /**
     * Runs one deferred task with {@code callback} recorded as the synchronization whose
     * after-commit work is executing, so a cache write it triggers runs inline instead of
     * registering a callback the current commit cannot visit.
     *
     * @param callback the synchronization owning this deferred work
     * @param task     the deferred task
     */
    private void runInCallback(TransactionSynchronization callback, Runnable task) {
      Thread current = Thread.currentThread();
      activeCallbacks.incrementAndGet();
      Object previous = runningCallbacks.put(current, callback);
      try {
        task.run();
      } finally {
        if (previous == null) {
          runningCallbacks.remove(current);
        } else {
          runningCallbacks.put(current, previous);
        }
        activeCallbacks.decrementAndGet();
      }
    }
  }
}
