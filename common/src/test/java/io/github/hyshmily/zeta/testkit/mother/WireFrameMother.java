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
package io.github.hyshmily.zeta.testkit.mother;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.sync.worker.HotSnapshot;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/** Factory methods producing valid sample {@link WireFrame} instances encoded via {@link WireCodec}. */
public final class WireFrameMother {

  public static final String DEFAULT_ORIGIN = "origin-node-1";
  public static final String DEFAULT_WORKER = "worker-1";
  public static final String DEFAULT_APP = "test-app";
  public static final long DEFAULT_EPOCH = 1L;
  public static final long DEFAULT_ID = 1L;

  private WireFrameMother() {
    throw new AssertionError("No WireFrameMother instances");
  }

  /** Encodes a single-key {@link SyncType#INVALIDATE} frame with default routing fields. */
  public static WireFrame syncInvalidate(String key, long version) {
    return syncInvalidate(DEFAULT_APP, DEFAULT_ORIGIN, 1L, DEFAULT_ID, key, version);
  }

  /** Encodes a single-key {@link SyncType#INVALIDATE} frame with explicit routing fields. */
  public static WireFrame syncInvalidate(
    @Nullable String appName,
    String originInstance,
    long originNodeId,
    long id,
    String key,
    long version
  ) {
    return WireCodec.encodeSync(appName, originInstance, originNodeId, SyncType.INVALIDATE, id, version, key);
  }

  /** Encodes a single-key {@link SyncType#REFRESH} frame with default routing fields. */
  public static WireFrame syncRefresh(String key, long version) {
    return WireCodec.encodeSync(DEFAULT_APP, DEFAULT_ORIGIN, 1L, SyncType.REFRESH, DEFAULT_ID, version, key);
  }

  /** Encodes a table-wide {@link SyncType#INVALIDATE_ALL} frame with default routing fields. */
  public static WireFrame syncClearAll(long version) {
    return WireCodec.encodeSync(DEFAULT_APP, DEFAULT_ORIGIN, 1L, SyncType.INVALIDATE_ALL, DEFAULT_ID, version, null);
  }

  /** Encodes a {@link SyncType#INVALIDATE_PREFIX} frame with default routing fields. */
  public static WireFrame syncClearPrefix(String prefix, long version) {
    return WireCodec.encodeSync(
      DEFAULT_APP,
      DEFAULT_ORIGIN,
      1L,
      SyncType.INVALIDATE_PREFIX,
      DEFAULT_ID,
      version,
      prefix
    );
  }

  /** Encodes a multi-key invalidation batch frame with default routing fields. */
  public static WireFrame syncBatch(List<SyncEntry> entries) {
    return WireCodec.encodeSyncBatch(DEFAULT_APP, DEFAULT_ORIGIN, 1L, DEFAULT_ID, entries);
  }

  /** Encodes a single-entry access report frame with default metadata. */
  public static WireFrame report(String key, long count) {
    return report(
      DEFAULT_APP,
      DEFAULT_ID,
      1_700_000_000_000L,
      DEFAULT_EPOCH,
      new String[] { key },
      new long[] { count }
    );
  }

  /** Encodes an access report frame from explicit parallel key/count arrays. */
  public static WireFrame report(
    String appName,
    long id,
    long timestamp,
    long targetEpoch,
    String[] keys,
    long[] counts
  ) {
    return WireCodec.encodeReport(new ReportMessage(id, appName, timestamp, targetEpoch, keys, counts, keys.length));
  }

  /** Encodes a HOT decision frame with default Worker metadata. */
  public static WireFrame decisionHot(String key, long version) {
    return decisionHot(key, version, DEFAULT_WORKER, DEFAULT_EPOCH, DEFAULT_ID, DEFAULT_APP);
  }

  /** Encodes a HOT decision frame with explicit Worker metadata. */
  public static WireFrame decisionHot(
    String key,
    long version,
    @Nullable String nodeId,
    long epoch,
    long id,
    @Nullable String appName
  ) {
    return WireCodec.encodeDecision(key, DecisionKind.HOT, version, epoch, id, nodeId, appName);
  }

  /** Encodes a COOL decision frame with default Worker metadata. */
  public static WireFrame decisionCool(String key, long version) {
    return decisionCool(key, version, DEFAULT_WORKER, DEFAULT_EPOCH, DEFAULT_ID, DEFAULT_APP);
  }

  /** Encodes a COOL decision frame with explicit Worker metadata. */
  public static WireFrame decisionCool(
    String key,
    long version,
    @Nullable String nodeId,
    long epoch,
    long id,
    @Nullable String appName
  ) {
    return WireCodec.encodeDecision(key, DecisionKind.COOL, version, epoch, id, nodeId, appName);
  }

  /** Encodes a heartbeat frame with default message id and application name. */
  public static WireFrame heartbeat(String workerId, long epoch) {
    return heartbeat(DEFAULT_ID, workerId, epoch, DEFAULT_APP);
  }

  /** Encodes a heartbeat frame with explicit fields. */
  public static WireFrame heartbeat(long id, String workerId, long epoch, @Nullable String appName) {
    return WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(id, workerId, epoch, appName));
  }

  /** Encodes a single-chunk final HOT snapshot containing {@code keys} with sequential versions. */
  public static WireFrame hotSnapshot(String workerId, long epoch, long fenceVersion, String... keys) {
    List<HotSnapshot.Entry> entries = new ArrayList<>(keys.length);
    for (int i = 0; i < keys.length; i++) {
      entries.add(new HotSnapshot.Entry(keys[i], i + 1L));
    }
    return WireCodec.encodeHotSnapshot(
      new HotSnapshot(DEFAULT_ID, workerId, epoch, fenceVersion, 0, true, entries, DEFAULT_APP)
    );
  }
}
