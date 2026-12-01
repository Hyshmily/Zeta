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

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Structured Worker heartbeat sender.
 *
 * <p>Each heartbeat carries the node id, this incarnation's epoch and the ready-to-serve flag, plus
 * the sender's tenant key when one is configured. The App's health gate reads epoch and readiness;
 * liveness is the heartbeat's own arrival cadence.
 *
 * <p>The epoch is node-local: {@code WorkerEpochStore} persists and increments it on each process
 * start, and the same value is stamped on this Worker's HOT/COOL decisions.
 *
 * <p>One message per call; the cadence belongs to {@code WorkerScheduling}, which owns every
 * periodic Worker task.
 */
@Slf4j
public class WorkerHeartbeatProducer {

  /** Writes the first successful-send anchor exactly once, even under concurrent callers. */
  private static final VarHandle START_TIME;

  static {
    try {
      START_TIME = MethodHandles.lookup().findVarHandle(WorkerHeartbeatProducer.class, "startTime", long.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * First successful heartbeat instant (monotonic axis) anchoring the ready-to-serve grace period.
   * Anchoring at the first accepted send, not bean construction, counts only the time the Worker
   * has actually been heartbeating; a slow context refresh or a transport outage before the first
   * send cannot consume the grace.
   */
  @SuppressWarnings("all")
  private volatile long startTime = Long.MIN_VALUE;

  /** Hands one encoded heartbeat to every connected instance of the tenant. */
  private final Consumer<WireFrame> sender;
  /** The HOT set, read only for the ready-to-serve decision. */
  private final HotKeyRegistry hotRegistry;
  /** This process's immutable node id and epoch. */
  private final WorkerIdentity identity;
  private final long readyGraceMs;

  /** This application's tenant key, stamped so another App on the transport can drop the heartbeat. */
  @Nullable
  private final String appName;

  /**
   * Creates a producer that stamps its application name on every heartbeat.
   *
   * @param sender            hands one encoded heartbeat to every connected instance
   * @param identity          this process's immutable node id and epoch
   * @param hotRegistry       the HOT set for the ready-to-serve check
   * @param readyGraceMs      grace period before reporting ready with an empty HOT set
   * @param appName           the sending application name, or {@code null} for no stamp
   */
  public WorkerHeartbeatProducer(
    Consumer<WireFrame> sender,
    WorkerIdentity identity,
    HotKeyRegistry hotRegistry,
    long readyGraceMs,
    @Nullable String appName
  ) {
    this.appName = appName;
    this.identity = identity;
    this.hotRegistry = hotRegistry;
    this.readyGraceMs = readyGraceMs;
    this.sender = sender;
  }

  /**
   * Whether this Worker is ready to serve hot-key detection.
   *
   * <p>Ready once the grace period elapsed or as soon as the HOT set is non-empty. The grace only
   * gates the ring-admission signal; it says nothing about detection state.
   *
   * @param now   the monotonic sample of this heartbeat
   * @param start the first successful-send instant, or {@link Long#MIN_VALUE} before one
   * @return {@code true} when the Worker considers itself ready
   */
  private boolean isReadyToServe(long now, long start) {
    long effectiveStart = start == Long.MIN_VALUE ? now : start;
    return now - effectiveStart >= readyGraceMs || hotRegistry.size() > 0;
  }

  /**
   * Builds and sends one heartbeat.
   *
   * <p>A failure is logged at WARN and otherwise ignored (fire-and-forget). The first successful
   * send anchors the ready grace, so a transport outage at startup does not consume it before the
   * Worker can receive reports.
   */
  public void sendHeartbeat() {
    try {
      long now = TimeSource.monotonicMillis();
      long start = startTime;
      WorkerHeartbeatMessage hb = new WorkerHeartbeatMessage(
        TimeSource.currentTimeMillis(),
        identity.nodeId(),
        identity.epoch(),
        isReadyToServe(now, start),
        appName
      );
      sender.accept(WireCodec.encodeHeartbeat(hb));
      if (start == Long.MIN_VALUE) {
        START_TIME.compareAndSet(this, Long.MIN_VALUE, now);
      }
    } catch (Exception e) {
      log.warn("Scheduled sendHeartbeat failed", e);
    }
  }
}
