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
 * The sync operation contract: the enum's wire codes and admission flags. Frame decoding is covered
 * by {@code WireCodecTest}, the event itself by {@code SyncEventTest}.
 */
class SyncTypeTest {

  /** Every constant keeps a stable wire code, and an undefined code names no operation. */
  @Test
  void syncTypeRoundTripsEveryWireCode() {
    for (SyncType type : SyncType.values()) {
      assertThat(SyncType.fromWire(type.wireCode())).isSameAs(type);
    }
    assertThat(SyncType.fromWire((byte) 0)).isNull();
    assertThat(SyncType.fromWire((byte) 9)).isNull();
    assertThat(SyncType.fromWire((byte) -1)).isNull();
  }

  /** The wire code is independent of the declaration order. */
  @Test
  void syncTypeWireCodesAreExplicit() {
    assertThat(SyncType.INVALIDATE.wireCode()).isEqualTo((byte) 1);
    assertThat(SyncType.REFRESH.wireCode()).isEqualTo((byte) 2);
    assertThat(SyncType.INVALIDATE_ALL.wireCode()).isEqualTo((byte) 3);
    assertThat(SyncType.INVALIDATE_PREFIX.wireCode()).isEqualTo((byte) 4);
    assertThat(SyncType.INVALIDATE_BATCH.wireCode()).isEqualTo((byte) 5);
  }

  /** The flags encode the clear-family and jitter contract per type. */
  @Test
  void syncTypeFlagsMatchTheWireContract() {
    assertThat(SyncType.INVALIDATE.isClear()).isFalse();
    assertThat(SyncType.INVALIDATE.needsJitter()).isFalse();
    assertThat(SyncType.INVALIDATE.isControl()).isTrue();

    assertThat(SyncType.REFRESH.isClear()).isFalse();
    assertThat(SyncType.REFRESH.needsJitter()).isTrue();

    assertThat(SyncType.INVALIDATE_ALL.isClear()).isTrue();
    assertThat(SyncType.INVALIDATE_PREFIX.isClear()).isTrue();
    assertThat(SyncType.INVALIDATE_BATCH.isClear()).isFalse();
  }

  /** At one stamp an INVALIDATE outranks a REFRESH, in the claim and in the batch reducer. */
  @Test
  void invalidateOutranksRefresh() {
    assertThat(SyncType.INVALIDATE.priority()).isGreaterThan(SyncType.REFRESH.priority());
  }
}
