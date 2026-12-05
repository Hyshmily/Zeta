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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.sync.local.Batch;
import io.github.hyshmily.zeta.sync.local.SyncEvent;
import io.github.hyshmily.zeta.sync.local.SyncType;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Batch")
class BatchTest {

  @Test
  @DisplayName("a clear batch keeps every clear and carries no winner")
  void clearBatchKeepsEveryClear() {
    SyncEvent prefix = new SyncEvent(1L, "users\u0000", SyncType.INVALIDATE_PREFIX, 9L);
    SyncEvent all = new SyncEvent(2L, null, SyncType.INVALIDATE_ALL, 5L);

    Batch.Clear batch = (Batch.Clear) Batch.reduce(List.of(prefix, all));

    assertThat(batch.events()).containsExactly(prefix, all);
  }

  @Test
  @DisplayName("a covered INVALIDATE is retained so the sync context hard-removes")
  void coveredInvalidateForbidsSoftExpire() {
    SyncEvent invalidate = new SyncEvent(1L, "key", SyncType.INVALIDATE, 1L);
    SyncEvent refresh = new SyncEvent(2L, "key", SyncType.REFRESH, 2L);

    Batch.Value batch = (Batch.Value) Batch.reduce(List.of(invalidate, refresh));

    assertThat(batch.winner().type()).isEqualTo(SyncType.REFRESH);
    assertThat(batch.coveredInvalidate()).isSameAs(invalidate);
    assertThat(batch.coveredInvalidate()).isNotNull();
  }

  @Test
  @DisplayName("every covered INVALIDATE is retained and the highest one is the fallback")
  void everyCoveredInvalidateIsRetained() {
    SyncEvent invalidate8 = new SyncEvent(1L, "key", SyncType.INVALIDATE, 8L);
    SyncEvent invalidate9 = new SyncEvent(2L, "key", SyncType.INVALIDATE, 9L);
    SyncEvent refresh = new SyncEvent(3L, "key", SyncType.REFRESH, 12L);

    Batch.Value batch = (Batch.Value) Batch.reduce(List.of(invalidate8, invalidate9, refresh));

    assertThat(batch.winner()).isSameAs(refresh);
    assertThat(batch.covered()).containsExactly(invalidate8, invalidate9);
    assertThat(batch.coveredInvalidate()).isSameAs(invalidate9);
    assertThat(batch.coveredInvalidate().version()).isEqualTo(9L);
  }

  @Test
  @DisplayName("at the same version an INVALIDATE outranks a REFRESH in either arrival order")
  void sameVersionInvalidateOutranksRefresh() {
    SyncEvent invalidate = new SyncEvent(1L, "key", SyncType.INVALIDATE, 5L);
    SyncEvent refresh = new SyncEvent(2L, "key", SyncType.REFRESH, 5L);

    for (List<SyncEvent> messages : List.of(List.of(refresh, invalidate), List.of(invalidate, refresh))) {
      Batch.Value batch = (Batch.Value) Batch.reduce(messages);

      assertThat(batch.winner().type()).isEqualTo(SyncType.INVALIDATE);
      assertThat(batch.covered()).extracting(SyncEvent::type).containsOnly(SyncType.REFRESH);
    }
  }

  @Test
  @DisplayName("a single-message batch carries no covered work")
  void singleMessageBatch() {
    SyncEvent message = new SyncEvent(1L, "key", SyncType.REFRESH, 3L);

    Batch.Value batch = (Batch.Value) Batch.reduce(List.of(message));

    assertThat(batch.winner()).isSameAs(message);
    assertThat(batch.covered()).isEmpty();
    assertThat(batch.coveredInvalidate()).isNull();
    assertThat(batch.winner().type()).isEqualTo(SyncType.REFRESH);
  }
}
