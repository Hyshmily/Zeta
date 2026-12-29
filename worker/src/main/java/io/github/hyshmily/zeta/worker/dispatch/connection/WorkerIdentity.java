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

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * This Worker process incarnation's identity: its stable node id, the epoch minted once at
 * startup, and the pool group it serves.
 *
 * <p>All three values are fixed for the lifetime of the process: the node id is the deployment's
 * instance id, {@link WorkerEpochStore} persists and increments the epoch on each start, and
 * {@code group} matches the {@code x-zeta-group-bin} handshake header.
 *
 * @param nodeId unique identity of this Worker node
 * @param epoch  node-local restart counter, fixed for this process
 * @param group  Worker pool group name
 */
@Internal
public record WorkerIdentity(String nodeId, long epoch, String group) {
  private static final Pattern GROUP_PATTERN = Pattern.compile("^[A-Za-z0-9_-]+$");

  /** Creates a Worker identity bound to {@link ZetaAppProperties#DEFAULT_GROUP}. */
  public WorkerIdentity(String nodeId, long epoch) {
    this(nodeId, epoch, ZetaAppProperties.DEFAULT_GROUP);
  }

  /**
   * Normalizes the node id and group and rejects an impossible incarnation header.
   *
   * @throws NullPointerException     when {@code nodeId} or {@code group} is {@code null}
   * @throws IllegalArgumentException when {@code nodeId} is blank, {@code epoch} is negative, or
   *                                  {@code group} does not match {@code ^[A-Za-z0-9_-]+$}
   */
  public WorkerIdentity {
    nodeId = Objects.requireNonNull(nodeId, "nodeId must not be null").trim();
    if (nodeId.isBlank()) {
      throw new IllegalArgumentException("a worker identity needs a non-blank node id");
    }
    if (epoch < 0L) {
      throw new IllegalArgumentException("epoch must not be negative: " + epoch);
    }
    group = Objects.requireNonNull(group, "group must not be null").trim();
    if (!GROUP_PATTERN.matcher(group).matches()) {
      throw new IllegalArgumentException("group must match ^[A-Za-z0-9_-]+$, got: " + group);
    }
  }
}
