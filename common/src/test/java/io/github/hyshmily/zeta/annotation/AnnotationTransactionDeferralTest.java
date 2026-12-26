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
package io.github.hyshmily.zeta.annotation;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Verifies transaction-boundary deferral for {@link ZetaCached}, {@link ZetaPut}, and
 * {@link ZetaInvalidate} over a real {@link ZetaFixture}.
 */
@ZetaUnitTest
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ)
class AnnotationTransactionDeferralTest {

  private ZetaFixture fixture;
  private AnnotationHarness harness;

  @BeforeEach
  void setUp() {
    fixture = ZetaFixture.create();
    harness = AnnotationHarness.create(fixture);
  }

  @AfterEach
  void tearDown() {
    if (TransactionSynchronizationManager.isSynchronizationActive()) {
      TransactionSynchronizationManager.clearSynchronization();
    }
    TransactionSynchronizationManager.setActualTransactionActive(false);
    TransactionSynchronizationManager.setCurrentTransactionReadOnly(false);
    harness.close();
    fixture.close();
  }

  private static void beginTx(boolean readOnly) {
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    TransactionSynchronizationManager.setCurrentTransactionReadOnly(readOnly);
  }

  private static void commitTx() {
    List<TransactionSynchronization> syncs = List.copyOf(TransactionSynchronizationManager.getSynchronizations());
    for (TransactionSynchronization sync : syncs) {
      sync.afterCommit();
    }
    for (TransactionSynchronization sync : syncs) {
      sync.afterCompletion(TransactionSynchronization.STATUS_COMMITTED);
    }
    TransactionSynchronizationManager.clearSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(false);
    TransactionSynchronizationManager.setCurrentTransactionReadOnly(false);
  }

  private static void rollbackTx() {
    List<TransactionSynchronization> syncs = List.copyOf(TransactionSynchronizationManager.getSynchronizations());
    for (TransactionSynchronization sync : syncs) {
      sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
    }
    TransactionSynchronizationManager.clearSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(false);
    TransactionSynchronizationManager.setCurrentTransactionReadOnly(false);
  }

  static class TxService {

    final AtomicInteger reads = new AtomicInteger();
    boolean sawResidentDuringBody;
    ZetaFixture probe;

    @ZetaCached(key = "'users:' + #p0")
    public String load(String id) {
      reads.incrementAndGet();
      return "v-" + id;
    }

    @ZetaPut(key = "'users:' + #p0", sync = true)
    public String saveSynced(String id, String value) {
      return value;
    }

    @ZetaInvalidate(key = "'users:' + #p0")
    public void removeDeferred(String id) {}

    @ZetaInvalidate(key = "'users:' + #p0", beforeInvocation = true)
    public void removeImmediate(String id) {
      sawResidentDuringBody = probe.cache().peek("users:" + id) != null;
    }
  }

  @Test
  void putDefersUntilCommitAndDiscardsOnRollback() {
    TxService service = harness.proxy(new TxService());

    beginTx(false);
    assertThat(service.saveSynced("1", "committed")).isEqualTo("committed");
    assertThat((Object) fixture.cache().peek("users:1")).isNull();
    assertThat(fixture.syncSink().frames()).isEmpty();

    commitTx();
    fixture.drainTasks();
    assertThat((Object) fixture.cache().peek("users:1")).isEqualTo("committed");
    assertThat(fixture.syncSink().count()).isEqualTo(1);

    beginTx(false);
    assertThat(service.saveSynced("2", "rolled-back")).isEqualTo("rolled-back");
    assertThat((Object) fixture.cache().peek("users:2")).isNull();
    rollbackTx();
    fixture.drainTasks();
    assertThat((Object) fixture.cache().peek("users:2")).isNull();
    assertThat(fixture.syncSink().count()).isEqualTo(1);
  }

  @Test
  void deferredInvalidationWaitsForCommitWhileBeforeInvocationRunsImmediately() {
    TxService target = new TxService();
    target.probe = fixture;
    TxService service = harness.proxy(target);

    fixture.zeta().put("users:1", "old");
    beginTx(false);
    service.removeDeferred("1");
    assertThat((Object) fixture.cache().peek("users:1")).isEqualTo("old");
    rollbackTx();
    assertThat((Object) fixture.cache().peek("users:1")).isEqualTo("old");

    beginTx(false);
    service.removeDeferred("1");
    assertThat((Object) fixture.cache().peek("users:1")).isEqualTo("old");
    commitTx();
    assertThat((Object) fixture.cache().peek("users:1")).isNull();

    fixture.zeta().put("users:2", "old");
    beginTx(false);
    service.removeImmediate("2");
    assertThat(target.sawResidentDuringBody).isFalse();
    assertThat((Object) fixture.cache().peek("users:2")).isNull();
    rollbackTx();
  }

  @Test
  void readWriteTransactionBypassesL1StoreWhileReadOnlyTransactionCaches() {
    TxService target = new TxService();
    TxService service = harness.proxy(target);

    beginTx(false);
    assertThat(service.load("1")).isEqualTo("v-1");
    assertThat((Object) fixture.cache().peek("users:1")).isNull();
    commitTx();

    beginTx(true);
    assertThat(service.load("1")).isEqualTo("v-1");
    assertThat((Object) fixture.cache().peek("users:1")).isEqualTo("v-1");
    assertThat(service.load("1")).isEqualTo("v-1");
    assertThat(target.reads).hasValue(2);
    commitTx();
  }
}
