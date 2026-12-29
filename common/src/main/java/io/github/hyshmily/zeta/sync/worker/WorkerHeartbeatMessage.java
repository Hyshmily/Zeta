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
package io.github.hyshmily.zeta.sync.worker;

import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Structured heartbeat message sent periodically by the Worker.
 *
 * <p>Broadcast to every App instance of the application, and also unicast to a session that has just
 * opened its downlink so a newly connected instance learns the Worker's incarnation immediately.
 * Every App instance consumes each heartbeat and matches it against its own app name before
 * recording it in the local {@link io.github.hyshmily.zeta.sharding.HealthView}.
 *
 * <p><b>Fields:</b>
 * <ul>
 *   <li>{@code epoch} — Worker restart counter. Handles the case where a Worker dies and its
 *       in-memory version counters reset, letting App instances detect restarts.</li>
 * </ul>
 *
 * <p>The frame layout lives in {@link io.github.hyshmily.zeta.transport.wire.WireCodec}.
 *
 * @param id       time-sortable message trace ID; {@code 0} when the sender declared none
 * @param workerId unique identifier of the originating Worker node; must not be {@code null}
 * @param epoch    Worker restart counter
 * @param appName  the sending application name, or {@code null} when the sender declares none
 * @param state    lifecycle state of the Worker incarnation; must not be {@code null}
 */
@Internal
public record WorkerHeartbeatMessage(
  long id,
  String workerId,
  long epoch,
  @Nullable String appName,
  WorkerState state
) {
  /** Creates an {@link WorkerState#ACTIVE} heartbeat message. */
  public WorkerHeartbeatMessage(long id, String workerId, long epoch, @Nullable String appName) {
    this(id, workerId, epoch, appName, WorkerState.ACTIVE);
  }

  /**
   * Normalizes the identity and the optional tenant; a missing identity or state cannot be recorded.
   *
   * <p>A negative epoch is rejected at the type, not only at the decoder: every same-node comparison
   * treats a higher epoch as the newer incarnation, so one negative record would outrank nothing
   * and be outranked by everything — a permanently stale Worker in the health table.
   */
  public WorkerHeartbeatMessage {
    workerId = Objects.requireNonNull(workerId, "workerId must not be null").trim();
    if (workerId.isBlank()) {
      throw new IllegalArgumentException("workerId must not be blank");
    }
    if (epoch < 0L) {
      throw new IllegalArgumentException("epoch must not be negative: " + epoch);
    }
    Objects.requireNonNull(state, "state must not be null");
    appName = appName == null || appName.isBlank() ? null : appName;
  }
}
