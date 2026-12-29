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
package io.github.hyshmily.zeta.transport.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.sync.worker.HotSnapshot;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/**
 * Pins the wire byte layout for every {@link WireFrame.Tag} and malformed negative frame against
 * human-readable {@code .hex} vectors under {@code wire-golden/}.
 *
 * <p>Run locally with {@code -Dzeta.golden.update=true} to regenerate vectors; CI rejects that flag.
 */
@ZetaUnitTest
class WireCodecGoldenTest {

  private static final boolean UPDATE = Boolean.getBoolean("zeta.golden.update");
  private static final WireCodec.ReportGate ACCEPT_ALL_REPORT = (ts, epoch, size) -> true;

  @Test
  void reportVectorMatchesEncoderAndDecodes() throws IOException {
    ReportMessage expected = new ReportMessage(
      1L,
      1_700_000_000_000L,
      17L,
      new String[] { "user:42", "user:43" },
      new long[] { 5L, Long.MAX_VALUE },
      2
    );
    WireFrame frame = verifyOrUpdate("report.hex", WireFrame.Tag.REPORT, WireCodec.encodeReport(expected));

    ReportMessage decoded = WireCodec.decodeReport(frame, ACCEPT_ALL_REPORT);

    assertThat(decoded).isNotNull();
    assertThat(decoded.id()).isEqualTo(expected.id());
    assertThat(decoded.timestamp()).isEqualTo(expected.timestamp());
    assertThat(decoded.targetEpoch()).isEqualTo(expected.targetEpoch());
    assertThat(decoded.size()).isEqualTo(expected.size());
    assertThat(decoded.keys()).containsExactly(expected.keys());
    assertThat(decoded.counts()).containsExactly(expected.counts());
  }

  @Test
  void syncSingleVectorsMatchEncoderAndDecode() throws IOException {
    assertSingleSync("sync-invalidate.hex", SyncType.INVALIDATE, 11L, 5L, "users:42");
    assertSingleSync("sync-refresh.hex", SyncType.REFRESH, 12L, 6L, "users:42");
    assertSingleSync("sync-invalidate-all.hex", SyncType.INVALIDATE_ALL, 13L, 7L, null);
    assertSingleSync("sync-invalidate-prefix.hex", SyncType.INVALIDATE_PREFIX, 14L, 8L, "users:");
  }

  @Test
  void syncBatchVectorMatchesEncoderAndDecodes() throws IOException {
    WireFrame encoded = WireCodec.encodeSyncBatch(
      "inst-1",
      7L,
      SyncType.INVALIDATE,
      15L,
      List.of(new SyncEntry("a", 7L), new SyncEntry("b", 9L))
    );
    WireFrame frame = verifyOrUpdate("sync-invalidate-batch.hex", WireFrame.Tag.SYNC, encoded);

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "inst-2");

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.originInstance()).isEqualTo("inst-1");
    assertThat(batch.originNodeId()).isEqualTo(7L);
    assertThat(batch.maxVersion()).isEqualTo(9L);
    assertThat(batch.entries()).containsExactly(
      new SyncEvent("a", SyncType.INVALIDATE, 7L, 15L),
      new SyncEvent("b", SyncType.INVALIDATE, 9L, 15L)
    );
  }

  @Test
  void syncRefreshBatchVectorMatchesEncoderAndDecodes() throws IOException {
    WireFrame encoded = WireCodec.encodeSyncBatch(
      "inst-1",
      7L,
      SyncType.REFRESH,
      16L,
      List.of(new SyncEntry("a", 7L), new SyncEntry("b", 9L))
    );
    WireFrame frame = verifyOrUpdate("sync-refresh-batch.hex", WireFrame.Tag.SYNC, encoded);

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "inst-2");

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.originInstance()).isEqualTo("inst-1");
    assertThat(batch.originNodeId()).isEqualTo(7L);
    assertThat(batch.maxVersion()).isEqualTo(9L);
    assertThat(batch.entries()).containsExactly(
      new SyncEvent("a", SyncType.REFRESH, 7L, 16L),
      new SyncEvent("b", SyncType.REFRESH, 9L, 16L)
    );
  }

  @Test
  void frameBatchVectorMatchesEncoderAndDecodes() throws IOException {
    WireFrame heartbeat = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(3L, "worker-1", 17L));
    WireFrame decision = WireCodec.encodeDecision("user:42", DecisionKind.HOT, 9L, 17L, 3L, "worker-1");
    WireFrame encoded = WireCodec.encodeFrameBatch(new WireFrame[] { heartbeat, decision }, 2);
    WireFrame frame = verifyOrUpdate("frame-batch.hex", WireFrame.Tag.BATCH, encoded);

    List<WireFrame> unpacked = new ArrayList<>();
    WireCodec.decodeFrameBatch(frame, unpacked::add);

    assertThat(unpacked).containsExactly(heartbeat, decision);
  }

  @Test
  void subscribeVectorsMatchEncoderAndDecode() throws IOException {
    WireFrame wildcard = verifyOrUpdate(
      "subscribe-wildcard.hex",
      WireFrame.Tag.SUBSCRIBE,
      WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false)
    );
    assertThat(WireCodec.decodeSubscribe(wildcard)).isEqualTo(
      new WireCodec.SubscribeMessage(PrefixSubscription.WILDCARD, false)
    );

    PrefixSubscription scopedSub = PrefixSubscription.of("orders:", "users:");
    WireFrame scoped = verifyOrUpdate(
      "subscribe-prefixes.hex",
      WireFrame.Tag.SUBSCRIBE,
      WireCodec.encodeSubscribe(scopedSub, false)
    );
    assertThat(WireCodec.decodeSubscribe(scoped)).isEqualTo(new WireCodec.SubscribeMessage(scopedSub, false));

    WireFrame additive = verifyOrUpdate(
      "subscribe-additive.hex",
      WireFrame.Tag.SUBSCRIBE,
      WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, true)
    );
    assertThat(WireCodec.decodeSubscribe(additive)).isEqualTo(
      new WireCodec.SubscribeMessage(PrefixSubscription.WILDCARD, true)
    );
  }

  @Test
  void decisionVectorsMatchEncoderAndDecode() throws IOException {
    assertDecision("decision-hot.hex", DecisionKind.HOT, 9L, 17L, 3L);
    assertDecision("decision-cool.hex", DecisionKind.COOL, 10L, 17L, 4L);
  }

  @Test
  void heartbeatVectorMatchesEncoderAndDecodes() throws IOException {
    WorkerHeartbeatMessage expected = new WorkerHeartbeatMessage(3L, "worker-1", 17L);
    WireFrame frame = verifyOrUpdate("heartbeat.hex", WireFrame.Tag.HEARTBEAT, WireCodec.encodeHeartbeat(expected));
    assertThat(WireCodec.decodeHeartbeat(frame)).isEqualTo(expected);

    WorkerHeartbeatMessage draining = new WorkerHeartbeatMessage(3L, "worker-1", 17L, WorkerState.DRAINING);
    WireFrame drainingFrame = verifyOrUpdate(
      "heartbeat-draining.hex",
      WireFrame.Tag.HEARTBEAT,
      WireCodec.encodeHeartbeat(draining)
    );
    assertThat(WireCodec.decodeHeartbeat(drainingFrame)).isEqualTo(draining);

    WorkerHeartbeatMessage warming = new WorkerHeartbeatMessage(3L, "worker-1", 17L, WorkerState.WARMING);
    WireFrame warmingFrame = verifyOrUpdate(
      "heartbeat-warming.hex",
      WireFrame.Tag.HEARTBEAT,
      WireCodec.encodeHeartbeat(warming)
    );
    assertThat(WireCodec.decodeHeartbeat(warmingFrame)).isEqualTo(warming);
  }

  @Test
  void hotSnapshotVectorMatchesEncoderAndDecodes() throws IOException {
    HotSnapshot expected = new HotSnapshot(
      7L,
      "worker-1",
      3L,
      42L,
      2,
      true,
      List.of(new HotSnapshot.Entry("user:42", 41L), new HotSnapshot.Entry("user:43", 42L))
    );
    WireFrame frame = verifyOrUpdate(
      "hot-snapshot.hex",
      WireFrame.Tag.HOT_SNAPSHOT,
      WireCodec.encodeHotSnapshot(expected)
    );

    assertThat(WireCodec.decodeHotSnapshot(frame)).isEqualTo(expected);
  }

  @Test
  void negativeMalformedVectorsAreHandledDeterministically() throws IOException {
    WireFrame truncated = loadFrame("bad-truncated-header.hex");
    assertThatThrownBy(() -> WireCodec.decodeDecision(truncated)).isInstanceOf(IllegalArgumentException.class);

    WireFrame unknownTag = loadFrame("bad-unknown-tag.hex");
    assertThat(Arrays.stream(WireFrame.Tag.values()).map(WireFrame.Tag::code)).doesNotContain(unknownTag.tag());

    WireFrame badVersion = loadFrame("bad-invalid-decision-version.hex");
    assertThatThrownBy(() -> WireCodec.decodeDecision(badVersion)).isInstanceOf(IllegalArgumentException.class);

    AtomicBoolean gateCalled = new AtomicBoolean();
    WireFrame oversized = loadFrame("bad-oversized-length.hex");
    assertThatThrownBy(() ->
      WireCodec.decodeReport(oversized, (ts, epoch, size) -> {
        gateCalled.set(true);
        return true;
      })
    ).isInstanceOf(IllegalArgumentException.class);
    assertThat(gateCalled).isFalse();

    WireFrame badUtf8 = loadFrame("bad-malformed-utf8.hex");
    WorkerHeartbeatMessage decodedUtf8 = WireCodec.decodeHeartbeat(badUtf8);
    assertThat(decodedUtf8.workerId()).isEqualTo("\uFFFD\uFFFD");

    WireFrame badDecisionEpoch = loadFrame("bad-negative-epoch.hex");
    assertThatThrownBy(() -> WireCodec.decodeDecision(badDecisionEpoch)).isInstanceOf(IllegalArgumentException.class);

    WireFrame badHeartbeatEpoch = loadFrame("bad-heartbeat-negative-epoch.hex");
    assertThatThrownBy(() -> WireCodec.decodeHeartbeat(badHeartbeatEpoch)).isInstanceOf(IllegalArgumentException.class);

    WireFrame badHeartbeatFlags = loadFrame("bad-heartbeat-unknown-flags.hex");
    assertThatThrownBy(() -> WireCodec.decodeHeartbeat(badHeartbeatFlags)).isInstanceOf(IllegalArgumentException.class);

    WireFrame badSubWildcard = loadFrame("bad-subscribe-wildcard-with-prefixes.hex");
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(badSubWildcard)).isInstanceOf(IllegalArgumentException.class);

    WireFrame badSubFlags = loadFrame("bad-subscribe-unknown-flags.hex");
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(badSubFlags)).isInstanceOf(IllegalArgumentException.class);
  }

  private static void assertSingleSync(
    String file,
    SyncType type,
    long id,
    long version,
    String key
  ) throws IOException {
    WireFrame encoded = WireCodec.encodeSync("inst-1", 7L, type, id, version, key);
    WireFrame frame = verifyOrUpdate(file, WireFrame.Tag.SYNC, encoded);

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "inst-2");

    assertThat(decoded).isEqualTo(new WireCodec.SingleSync("inst-1", 7L, new SyncEvent(key, type, version, id)));
  }

  private static void assertDecision(
    String file,
    DecisionKind kind,
    long version,
    long epoch,
    long id
  ) throws IOException {
    WireFrame encoded = WireCodec.encodeDecision("user:42", kind, version, epoch, id, "worker-1");
    WireFrame frame = verifyOrUpdate(file, WireFrame.Tag.DECISION, encoded);

    WorkerDecision decoded = WireCodec.decodeDecision(frame);

    assertThat(decoded).isEqualTo(
      new WorkerDecision("user:42", new DecisionStamp(version, "worker-1", epoch, kind), id)
    );
  }

  private static WireFrame verifyOrUpdate(String fileName, WireFrame.Tag tag, WireFrame encoded) throws IOException {
    assertThat(encoded.tag()).isEqualTo(tag.code());
    if (UPDATE) {
      failIfCi();
      updateHexFile(fileName, encoded.bytes());
      return encoded;
    }
    WireFrame golden = loadFrame(fileName);
    assertThat(golden.tag()).isEqualTo(tag.code());
    assertThat(encoded.bytes()).as("golden vector %s", fileName).containsExactly(golden.bytes());
    return golden;
  }

  private static void failIfCi() {
    String ci = System.getenv("CI");
    boolean inCi = ci != null && !ci.isBlank() && !"false".equalsIgnoreCase(ci.trim()) && !"0".equals(ci.trim());
    if (inCi) {
      throw new IllegalStateException("zeta.golden.update must not be enabled in CI");
    }
  }

  private static WireFrame loadFrame(String fileName) throws IOException {
    try (InputStream stream = WireCodecGoldenTest.class.getResourceAsStream("/wire-golden/" + fileName)) {
      assertThat(stream).as("missing golden vector %s", fileName).isNotNull();
      String text = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
      return new WireFrame(parseHex(text));
    }
  }

  private static byte[] parseHex(String text) {
    StringBuilder digits = new StringBuilder();
    for (String line : text.split("\\R")) {
      int hash = line.indexOf('#');
      String body = hash >= 0 ? line.substring(0, hash) : line;
      for (int i = 0; i < body.length(); i++) {
        char ch = body.charAt(i);
        if (!Character.isWhitespace(ch)) {
          digits.append(ch);
        }
      }
    }
    assertThat(digits.length() % 2)
      .as("even number of hex digits")
      .isZero();
    byte[] out = new byte[digits.length() / 2];
    for (int i = 0; i < out.length; i++) {
      int hi = Character.digit(digits.charAt(i * 2), 16);
      int lo = Character.digit(digits.charAt(i * 2 + 1), 16);
      assertThat(hi)
        .as("hex digit at %d", i * 2)
        .isBetween(0, 15);
      assertThat(lo)
        .as("hex digit at %d", i * 2 + 1)
        .isBetween(0, 15);
      out[i] = (byte) ((hi << 4) | lo);
    }
    return out;
  }

  private static void updateHexFile(String fileName, byte[] bytes) throws IOException {
    Path path = locateVectorFile(fileName);
    StringBuilder header = new StringBuilder();
    if (Files.isRegularFile(path)) {
      for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
        if (line.trim().startsWith("#")) {
          header.append(line).append('\n');
        }
      }
    }
    StringBuilder out = new StringBuilder(header);
    if (!header.isEmpty()) {
      out.append('\n');
    }
    for (int i = 0; i < bytes.length; i++) {
      if (i > 0) {
        out.append(i % 16 == 0 ? '\n' : ' ');
      }
      out.append(String.format("%02X", bytes[i]));
    }
    out.append('\n');
    Files.createDirectories(path.getParent());
    Files.writeString(path, out.toString(), StandardCharsets.UTF_8);
  }

  private static Path locateVectorFile(String fileName) {
    String root = System.getProperty("maven.multiModuleProjectDirectory");
    if (root != null && !root.isBlank()) {
      return Path.of(root, "common", "src", "test", "resources", "wire-golden", fileName);
    }
    Path direct = Path.of("src", "test", "resources", "wire-golden", fileName);
    if (Files.isDirectory(direct.getParent())) {
      return direct;
    }
    return Path.of("common", "src", "test", "resources", "wire-golden", fileName);
  }
}
