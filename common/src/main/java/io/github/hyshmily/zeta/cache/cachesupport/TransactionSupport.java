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

import static org.springframework.transaction.support.TransactionSynchronization.STATUS_COMMITTED;

import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.util.Internal;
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
 * {@link #registerAfterCommit(Runnable)}); one registered from inside {@code afterCompletion}
 * is never visited at all, so such a hook must run the operation immediately
 * ({@code InvalidatePolicy.immediate(true)} for an invalidation) or after the
 * transaction has fully completed.
 */
@Internal
public final class TransactionSupport {

  /**
   * The synchronization whose {@code afterCommit} / {@code afterCompletion} callback this thread is
   * running, or {@code null} outside one.
   *
   * <p>Recording the instance rather than a depth counter is what separates "the transaction whose
   * afterCommit is running" from "a new transaction started from inside it": a {@code REQUIRES_NEW}
   * call suspends this transaction's synchronization list and installs its own, so the recorded
   * instance is no longer part of the current thread's list and deferral applies to the new
   * transaction again.
   *
   * <p>No initial value: {@code null} is "not in an after-commit callback", so a business thread
   * that never runs one creates no {@code ThreadLocalMap} entry.
   */
  private static final ThreadLocal<TransactionSynchronization> AFTER_COMMIT_SYNC = new ThreadLocal<>();

  /**
   * Utility class — no instantiation.
   */
  private TransactionSupport() {}

  /**
   * Whether this thread is still inside the after-commit work of the transaction it is currently
   * bound to, as opposed to a transaction nested inside that work.
   *
   * <p>The list check is the discriminator: a suspended-and-replaced list does not contain the
   * recorded synchronization, while the same transaction's list always does. After Spring clears
   * the list for {@code afterCompletion}, an absent list still names the transaction the callback
   * belongs to.
   *
   * @return {@code true} when deferral must be suppressed for the transaction in scope
   */
  private static boolean isInCurrentTransactionAfterCommit() {
    TransactionSynchronization active = AFTER_COMMIT_SYNC.get();
    if (active == null) {
      return false;
    }
    return (
      !TransactionSynchronizationManager.isSynchronizationActive() ||
      TransactionSynchronizationManager.getSynchronizations().contains(active)
    );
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
   * drops the write entirely when the method later throws. The flag also stays true for the whole
   * {@code afterCommit} phase, so it cannot gate a nested write on its own either.
   *
   * @return {@code true} when deferred work would run in {@code afterCommit} of a real transaction
   */
  private static boolean isTransactionActive() {
    return (
      TransactionSynchronizationManager.isSynchronizationActive() &&
      TransactionSynchronizationManager.isActualTransactionActive() &&
      !isInCurrentTransactionAfterCommit()
    );
  }

  /**
   * Whether a write-path task must wait for {@code afterCommit}: the transaction is
   * active and the caller did not request an immediate run. This is the single owner
   * of that decision for both {@link #run} and the clear paths.
   *
   * @param immediate {@code true} runs on the calling thread even inside a transaction
   * @return {@code true} when the task belongs in {@code afterCommit}
   */
  public static boolean isDeferred(boolean immediate) {
    return !immediate && isTransactionActive();
  }

  /**
   * Whether a real read-write Spring transaction is active on the current thread, excluding work
   * already executing inside an {@code afterCommit} callback.
   *
   * <p>A read performed inside one may observe that transaction's own uncommitted writes, so its
   * loaded value must not be shared with a concurrent follower or stored in L1. This deliberately
   * does not require {@link TransactionSynchronizationManager#isSynchronizationActive()}: with
   * {@code SYNCHRONIZATION_NEVER} a real transaction has no synchronization, and the read must
   * still be isolated. A read-only transaction declared none of its own writes, so its value is
   * committed data and may be shared and stored like any other read.
   *
   * @return {@code true} only when an actual transaction is active and not marked read-only
   */
  public static boolean isReadWriteTransactionActive() {
    return (
      TransactionSynchronizationManager.isActualTransactionActive() &&
      !TransactionSynchronizationManager.isCurrentTransactionReadOnly() &&
      !isInCurrentTransactionAfterCommit()
    );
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
    if (isDeferred(immediate)) {
      registerAfterCommit(task);
    } else {
      task.run();
    }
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
  private static void registerAfterCommit(Runnable task) {
    TransactionSynchronizationManager.registerSynchronization(
      new TransactionSynchronization() {
        private boolean ran;

        @Override
        public void afterCommit() {
          ran = true;
          // The committing thread runs one deferred task; a failure reaches the commit caller
          // as a transaction-system error instead of being silently skipped.
          runInAfterCommit(this, task);
        }

        @Override
        public void afterCompletion(int status) {
          if (!ran && status == STATUS_COMMITTED) {
            ran = true;
            runInAfterCommit(this, task);
          }
        }
      }
    );
  }

  /**
   * Runs one deferred task with {@code sync} recorded as the transaction whose after-commit work is
   * executing, so a cache write it triggers runs inline instead of registering a callback the
   * current commit cannot visit.
   *
   * @param sync the synchronization owning this deferred work
   * @param task the deferred task
   */
  private static void runInAfterCommit(TransactionSynchronization sync, Runnable task) {
    TransactionSynchronization previous = AFTER_COMMIT_SYNC.get();
    AFTER_COMMIT_SYNC.set(sync);
    try {
      task.run();
    } finally {
      if (previous == null) {
        AFTER_COMMIT_SYNC.remove();
      } else {
        AFTER_COMMIT_SYNC.set(previous);
      }
    }
  }
}
