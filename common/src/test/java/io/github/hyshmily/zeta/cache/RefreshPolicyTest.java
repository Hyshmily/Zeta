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

import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Contracts for {@link RefreshPolicy} factories, copy setters, and transaction deferral. */
class RefreshPolicyTest {

  @Test
  @DisplayName("factories and copy setters cover all four sync/immediate combinations without mutation")
  void factoriesAndCopySettersCoverAllCombinations() {
    RefreshPolicy defaults = RefreshPolicy.defaults();
    assertThat(defaults.sync()).isFalse();
    assertThat(defaults.immediate()).isFalse();

    assertThat(RefreshPolicy.synced()).satisfies(policy -> {
      assertThat(policy.sync()).isTrue();
      assertThat(policy.immediate()).isFalse();
    });
    assertThat(RefreshPolicy.localImmediate()).satisfies(policy -> {
      assertThat(policy.sync()).isFalse();
      assertThat(policy.immediate()).isTrue();
    });
    assertThat(RefreshPolicy.syncedImmediate()).satisfies(policy -> {
      assertThat(policy.sync()).isTrue();
      assertThat(policy.immediate()).isTrue();
    });

    assertThat(defaults.withSync(true)).isSameAs(RefreshPolicy.synced());
    assertThat(defaults.withImmediate(true)).isSameAs(RefreshPolicy.localImmediate());
    assertThat(RefreshPolicy.syncedImmediate().withSync(false)).isSameAs(RefreshPolicy.localImmediate());
    assertThat(RefreshPolicy.syncedImmediate().withImmediate(false)).isSameAs(RefreshPolicy.synced());
    assertThat(defaults.sync()).isFalse();
    assertThat(defaults.immediate()).isFalse();
  }

  @Test
  @DisplayName("defaults and synced defer inside an active transaction until afterCommit")
  void defaultAndSyncedDeferUntilAfterCommit() {
    try (StampTestSupport support = new StampTestSupport()) {
      TransactionSynchronizationManager.initSynchronization();
      TransactionSynchronizationManager.setActualTransactionActive(true);
      try {
        support.cache.refresh("local-k", () -> "v-local", RefreshPolicy.defaults(), null);
        support.cache.refresh("synced-k", () -> "v-synced", RefreshPolicy.synced(), null);

        assertThat(support.l1.getIfPresent("local-k")).isNull();
        assertThat(support.l1.getIfPresent("synced-k")).isNull();
        assertThat(support.refreshRecords).isEmpty();

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
          sync.afterCommit();
        }

        assertThat(support.cache.<String>peek("local-k")).isEqualTo("v-local");
        assertThat(support.cache.<String>peek("synced-k")).isEqualTo("v-synced");
        assertThat(support.refreshRecords)
          .extracting(entry -> entry.key())
          .containsExactly("synced-k");
      } finally {
        TransactionSynchronizationManager.clear();
      }
    }
  }

  @Test
  @DisplayName("localImmediate and syncedImmediate bypass active-transaction deferral")
  void immediatePoliciesExecuteOnCallingThread() {
    try (StampTestSupport support = new StampTestSupport()) {
      TransactionSynchronizationManager.initSynchronization();
      TransactionSynchronizationManager.setActualTransactionActive(true);
      try {
        AtomicInteger calls = new AtomicInteger();

        support.cache.refresh("local-imm", () -> "v-" + calls.incrementAndGet(), RefreshPolicy.localImmediate(), null);
        support.cache.refresh(
          "synced-imm",
          () -> "v-" + calls.incrementAndGet(),
          RefreshPolicy.syncedImmediate(),
          null
        );

        assertThat(calls).hasValue(2);
        assertThat(TransactionSynchronizationManager.getSynchronizations()).isEmpty();
        assertThat(support.cache.<String>peek("local-imm")).isEqualTo("v-1");
        assertThat(support.cache.<String>peek("synced-imm")).isEqualTo("v-2");
        assertThat(support.refreshRecords)
          .extracting(entry -> entry.key())
          .containsExactly("synced-imm");
      } finally {
        TransactionSynchronizationManager.clear();
      }
    }
  }
}
