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
package io.github.hyshmily.zeta.sharding;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.util.TimeSource;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.I_Result;

/**
 * Verifies that a stale {@link ClusterHealth#isClusterHealthy()} computation cannot overwrite a
 * concurrent invalidation in the packed 64-bit {@code healthCache} word.
 */
@JCStressTest
@Outcome(id = "0", expect = ACCEPTABLE, desc = "Invalidation generation rejected any stale healthy verdict.")
@Outcome(id = "1", expect = FORBIDDEN, desc = "Stale healthy verdict poisoned the cache after worker removal.")
@State
public class ClusterHealthCacheJCStressTest {

  private static final long FROZEN_MS = 10_000L;
  private static final String WORKER_ID = "w1";

  private final ClusterHealth health;

  public ClusterHealthCacheJCStressTest() {
    TimeSource.freeze(FROZEN_MS, FROZEN_MS);
    health = new ClusterHealth(60_000L, 60_000L, false, 0L);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, WORKER_ID, 1L, null));
  }

  @Actor
  public void readHealth() {
    health.isClusterHealthy();
  }

  @Actor
  public void removeWorker() {
    health.removeRecord(WORKER_ID);
  }

  @Arbiter
  public void check(I_Result r) {
    r.r1 = health.isClusterHealthy() ? 1 : 0;
  }
}
