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

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

/** Pins the heartbeat record invariants for identity, epoch, and lifecycle state. */
@ZetaUnitTest
class WorkerHeartbeatMessageTest {

  @Test
  void constructor_shouldSetAllFields() {
    WorkerHeartbeatMessage hb = new WorkerHeartbeatMessage(3L, "w-1", 2L);

    assertThat(hb.id()).isEqualTo(3L);
    assertThat(hb.workerId()).isEqualTo("w-1");
    assertThat(hb.epoch()).isEqualTo(2L);
    assertThat(hb.state()).isEqualTo(WorkerState.ACTIVE);

    WorkerHeartbeatMessage draining = new WorkerHeartbeatMessage(4L, "w-2", 5L, WorkerState.DRAINING);
    assertThat(draining.state()).isEqualTo(WorkerState.DRAINING);

    WorkerHeartbeatMessage warming = new WorkerHeartbeatMessage(5L, "w-3", 6L, WorkerState.WARMING);
    assertThat(warming.state()).isEqualTo(WorkerState.WARMING);

    assertThatThrownBy(() -> new WorkerHeartbeatMessage(6L, "w-4", 7L, null))
      .isInstanceOf(NullPointerException.class)
      .hasMessageContaining("state");
  }

  @Test
  void constructor_trimsTheWorkerId() {
    assertThat(new WorkerHeartbeatMessage(0L, "  w-42  ", 0L).workerId()).isEqualTo("w-42");
  }

  @Test
  void constructor_rejectsNullOrBlankWorkerId() {
    assertThatThrownBy(() -> new WorkerHeartbeatMessage(0L, null, 0L))
      .isInstanceOf(NullPointerException.class)
      .hasMessageContaining("workerId");
    assertThatThrownBy(() -> new WorkerHeartbeatMessage(0L, "   ", 0L))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("workerId");
  }
}
