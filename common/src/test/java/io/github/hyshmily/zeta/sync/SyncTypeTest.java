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
package io.github.hyshmily.zeta.sync;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sync.local.SyncType;
import org.junit.jupiter.api.Test;

/**
 * The sync operation vocabulary and semantic predicates. Wire codes and framing are covered by
 * {@code WireCodecTest}, batch priority by {@code BatchTest}, and event invariants by
 * {@code SyncEventTest}.
 */
class SyncTypeTest {

  /** The business vocabulary is exactly the four operations a policy or hook can observe. */
  @Test
  void syncTypeIsTheBusinessVocabularyOnly() {
    assertThat(SyncType.values()).containsExactly(
      SyncType.INVALIDATE,
      SyncType.REFRESH,
      SyncType.INVALIDATE_ALL,
      SyncType.INVALIDATE_PREFIX
    );
  }

  /** Semantic predicates partition the four operations cleanly between clears, refreshes, and single removals. */
  @Test
  void syncTypePredicatesClassifyEveryOperation() {
    assertThat(SyncType.INVALIDATE.isClear()).isFalse();
    assertThat(SyncType.INVALIDATE.isRefresh()).isFalse();

    assertThat(SyncType.REFRESH.isClear()).isFalse();
    assertThat(SyncType.REFRESH.isRefresh()).isTrue();

    assertThat(SyncType.INVALIDATE_ALL.isClear()).isTrue();
    assertThat(SyncType.INVALIDATE_ALL.isRefresh()).isFalse();

    assertThat(SyncType.INVALIDATE_PREFIX.isClear()).isTrue();
    assertThat(SyncType.INVALIDATE_PREFIX.isRefresh()).isFalse();
  }
}
