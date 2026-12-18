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
package io.github.hyshmily.zeta.worker.dispatch.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Contract for {@link WorkerIdentity} normalization and header invariants. */
class WorkerIdentityTest {

  @Test
  @DisplayName("node id is trimmed and epoch may be zero")
  void nodeIdIsTrimmed() {
    WorkerIdentity identity = new WorkerIdentity("  worker-1  ", 0L);

    assertThat(identity.nodeId()).isEqualTo("worker-1");
    assertThat(identity.epoch()).isZero();
  }

  @Test
  @DisplayName("blank node id and negative epoch are rejected at construction")
  void invalidIdentityIsRejected() {
    assertThatThrownBy(() -> new WorkerIdentity(null, 1L)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new WorkerIdentity("   ", 1L)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new WorkerIdentity("worker-1", -1L)).isInstanceOf(IllegalArgumentException.class);
  }
}
