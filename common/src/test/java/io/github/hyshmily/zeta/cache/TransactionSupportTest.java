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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Tests for {@link TransactionSupport}: synchronous execution outside a transaction,
 * deferral to {@code afterCommit} inside one, and failure propagation.
 */
@ZetaUnitTest
class TransactionSupportTest {

  /**
   * Verifies that {@code run(false, ...)} executes the action synchronously when there is no active transaction.
   */
  @Test
  void run_shouldExecuteSynchronouslyOutsideTransaction() {
    AtomicBoolean executed = new AtomicBoolean(false);
    TransactionSupport.run(false, () -> executed.set(true));
    assertThat(executed).isTrue();
  }

  /**
   * Verifies that an exception thrown inside {@code run(false, ...)} propagates to the caller
   * when called outside a transaction (fault mode: exception propagation).
   */
  @Test
  void run_withException_shouldPropagate() {
    assertThatThrownBy(() ->
      TransactionSupport.run(false, () -> {
        throw new RuntimeException("task-failed");
      })
    )
      .isInstanceOf(RuntimeException.class)
      .hasMessage("task-failed");
  }

  /**
   * Verifies that {@code run(false, ...)} executes the task even when the task throws,
   * and the exception is not wrapped (fault mode: bare exception propagation).
   */
  @Test
  void run_withCheckedExceptionInRunnable_shouldPropagate() {
    assertThatThrownBy(() ->
      TransactionSupport.run(false, () -> {
        throw new IllegalStateException("state-error");
      })
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("state-error");
  }

  // ── Transaction-aware paths ──

  /**
   * Verifies that {@code run(false, ...)} defers the task when a transaction is active,
   * and executes it only after commit.
   */
  @Test
  void run_withinTransaction_shouldDeferAfterCommit() {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      AtomicBoolean executed = new AtomicBoolean(false);
      TransactionSupport.run(false, () -> executed.set(true));

      assertThat(executed).isFalse();

      TransactionSynchronizationManager.getSynchronizations().forEach(s -> s.afterCommit());

      assertThat(executed).isTrue();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * Verifies that a failure inside the deferred {@code afterCommit} body is logged and rethrown
   * to the committing caller (P0-4) — a post-commit cache failure must never be silent.
   */
  @Test
  void run_withinTransaction_failure_shouldRethrow() {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      TransactionSupport.run(false, () -> {
        throw new IllegalStateException("post-commit-fail");
      });

      assertThatThrownBy(() -> TransactionSynchronizationManager.getSynchronizations().forEach(s -> s.afterCommit()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("post-commit-fail");
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * Spring snapshots the synchronization list before invoking {@code afterCommit}, so a task
   * registered from inside our callback is never visited. It must run inline instead of being
   * silently discarded with the transaction.
   */
  @Test
  void aTaskRegisteredInsideAfterCommitRunsInline() {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      AtomicBoolean executed = new AtomicBoolean(false);
      TransactionSupport.run(false, () -> TransactionSupport.run(false, () -> executed.set(true)));

      assertThat(TransactionSynchronizationManager.getSynchronizations()).hasSize(1);
      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

      assertThat(executed).isTrue();
      assertThat(TransactionSynchronizationManager.getSynchronizations())
        .as("the nested task did not register a callback the commit cannot visit")
        .hasSize(1);
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * Spring's default {@code SYNCHRONIZATION_ALWAYS} strategy initializes a synchronization even
   * when {@code SUPPORTS}/{@code NOT_SUPPORTED}/{@code NEVER} found no transaction to join. The data
   * source is then in auto-commit, so deferring would drop the cache update of an already durable
   * write whenever the method throws before returning.
   */
  @Test
  void aSynchronizationWithoutATransactionMustNotDefer() {
    TransactionSynchronizationManager.initSynchronization();
    try {
      AtomicBoolean executed = new AtomicBoolean(false);
      TransactionSupport.run(false, () -> executed.set(true));

      assertThat(executed).isTrue();
      assertThat(TransactionSupport.isDeferred(false)).isFalse();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * With {@code SYNCHRONIZATION_NEVER} a real transaction has no synchronization: the write path
   * cannot defer, but the read path must still isolate its uncommitted values.
   */
  @Test
  void aReadWriteTransactionHidesUncommittedWritesWithoutSynchronization() {
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      assertThat(TransactionSupport.isReadWriteTransactionActive()).isTrue();
      assertThat(TransactionSupport.isDeferred(false)).isFalse();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /** A read-only transaction declared no writes of its own, so a read of it may be shared. */
  @Test
  void aReadOnlyTransactionDoesNotHideUncommittedWrites() {
    TransactionSynchronizationManager.setActualTransactionActive(true);
    TransactionSynchronizationManager.setCurrentTransactionReadOnly(true);
    try {
      assertThat(TransactionSupport.isReadWriteTransactionActive()).isFalse();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * A task registered inside an {@code afterCommit} callback runs inline even though the transaction
   * is still the thread's actual transaction until cleanup.
   */
  @Test
  void afterCommitDepthSuppressesBothTransactionFlags() {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      AtomicBoolean readWrite = new AtomicBoolean(true);
      TransactionSupport.run(false, () -> readWrite.set(TransactionSupport.isReadWriteTransactionActive()));

      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

      assertThat(readWrite).isFalse();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * A transaction started from inside {@code afterCommit} suspends this transaction's
   * synchronization list and installs its own. Deferral must resume for it, or the nested write
   * runs before the new transaction commits and survives its rollback.
   */
  @Test
  void aTransactionStartedInsideAfterCommitDefersAgain() {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      AtomicBoolean nestedDeferred = new AtomicBoolean();
      AtomicBoolean nestedReadWrite = new AtomicBoolean();
      TransactionSupport.run(false, () -> {
        // What a REQUIRES_NEW join does to the thread: clear this transaction's synchronizations,
        // then install the new transaction's own list.
        TransactionSynchronizationManager.clearSynchronization();
        TransactionSynchronizationManager.initSynchronization();
        nestedDeferred.set(TransactionSupport.isDeferred(false));
        nestedReadWrite.set(TransactionSupport.isReadWriteTransactionActive());
      });

      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

      assertThat(nestedDeferred).as("the nested transaction defers its own writes").isTrue();
      assertThat(nestedReadWrite).as("the nested transaction is read-write again").isTrue();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * A task registered by another synchronization's {@code afterCommit} callback is absent from the
   * snapshot Spring is iterating. Its own callback runs from {@code afterCompletion} instead of
   * being lost at cleanup.
   */
  @Test
  void aTaskRegisteredByAnotherAfterCommitCallbackRunsOnCompletion() {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      AtomicBoolean executed = new AtomicBoolean(false);
      TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
          @Override
          public void afterCommit() {
            TransactionSupport.run(false, () -> executed.set(true));
          }
        }
      );

      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
      assertThat(executed).as("the commit snapshot cannot revisit the late callback").isFalse();

      TransactionSynchronizationManager.getSynchronizations().forEach(s ->
        s.afterCompletion(TransactionSynchronization.STATUS_COMMITTED)
      );
      assertThat(executed).isTrue();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * A {@code REQUIRES_NEW} that runs with {@code SYNCHRONIZATION_NEVER} from inside an
   * {@code afterCommit} callback has no synchronization list — the same observable state as a
   * committed transaction during {@code afterCompletion}. Treating the missing list as "still the
   * committed transaction's work" let the nested transaction inherit that answer: its uncommitted
   * rows looked committed, so a load could be shared with a follower and stored in L1.
   */
  @Test
  void aSynchronizationFreeTransactionInsideAfterCommitIsStillReadWrite() {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      AtomicBoolean readWrite = new AtomicBoolean();
      AtomicBoolean deferred = new AtomicBoolean(true);
      TransactionSupport.run(false, () -> {
        // What REQUIRES_NEW + SYNCHRONIZATION_NEVER does to the thread: this transaction's list is
        // suspended, and the new transaction installs none.
        TransactionSynchronizationManager.clearSynchronization();
        readWrite.set(TransactionSupport.isReadWriteTransactionActive());
        deferred.set(TransactionSupport.isDeferred(false));
      });

      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

      assertThat(readWrite).as("the nested transaction's writes are uncommitted").isTrue();
      assertThat(deferred).as("no list exists to register a callback on").isFalse();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  /**
   * spring-tx is optional while this class sits on the L1 write path of every deployment: a gateway
   * or a Redis-only HTTP service that joins no transaction never has it, and must still be able to
   * put, invalidate and refresh. Loading the class in a loader that hides
   * {@code org.springframework.transaction} reproduces that class path exactly.
   */
  @Test
  void theWritePathWorksWithoutSpringTxOnTheClassPath() throws Exception {
    URL location = TransactionSupport.class.getProtectionDomain().getCodeSource().getLocation();
    try (
      URLClassLoader isolated = new HiddenTransactionLoader(
        new URL[] { location },
        TransactionSupport.class.getClassLoader()
      )
    ) {
      Class<?> support = Class.forName(TransactionSupport.class.getName(), true, isolated);
      assertThat(support).as("the isolated loader must define its own copy").isNotSameAs(TransactionSupport.class);

      AtomicBoolean executed = new AtomicBoolean();
      support.getMethod("run", boolean.class, Runnable.class).invoke(null, false, (Runnable) () -> executed.set(true));
      assertThat(executed).isTrue();
      assertThat(support.getMethod("isDeferred", boolean.class).invoke(null, false)).isEqualTo(false);
      assertThat(support.getMethod("isReadWriteTransactionActive").invoke(null)).isEqualTo(false);
    }
  }

  /** A loader that reproduces a deployment without the optional {@code spring-tx} artifact. */
  private static final class HiddenTransactionLoader extends URLClassLoader {

    HiddenTransactionLoader(URL[] urls, ClassLoader parent) {
      super(urls, parent);
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (name.startsWith("org.springframework.transaction.")) {
        throw new ClassNotFoundException(name);
      }
      if (isOwned(name)) {
        synchronized (getClassLoadingLock(name)) {
          Class<?> loaded = findLoadedClass(name);
          if (loaded == null) {
            loaded = findClass(name);
          }
          if (resolve) {
            resolveClass(loaded);
          }
          return loaded;
        }
      }
      return super.loadClass(name, resolve);
    }

    /** The facade and its nested bridges must all come from this loader, or the nesting mixes. */
    private static boolean isOwned(String name) {
      String support = TransactionSupport.class.getName();
      return name.equals(support) || name.startsWith(support + "$");
    }
  }
}
