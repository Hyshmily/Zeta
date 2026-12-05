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
package io.github.hyshmily.zeta.worker.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Pins the snapshot chunk budget against the encoded frame size: the wire writes UTF-8 bytes, so a
 * chunk sized by UTF-16 length can grow almost threefold for non-ASCII keys.
 */
class HotSnapshotPublisherTest {

  @Test
  void nonAsciiKeysKeepEveryChunkInsideAModestTransportFrame() {
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    List<HE> entries = new ArrayList<>();
    for (int i = 0; i < 600; i++) {
      HE entry = mock(HE.class);
      when(entry.key()).thenReturn("热".repeat(100) + i);
      when(entry.version()).thenReturn((long) i + 1L);
      entries.add(entry);
    }
    when(registry.hotEntries()).thenReturn(entries);
    when(registry.lastDecisionVersion()).thenReturn(1L);
    HotSnapshotPublisher publisher = new HotSnapshotPublisher(registry, new WorkerIdentity("worker-1", 7L), "order");
    List<WireFrame> frames = new ArrayList<>();

    publisher.publish(frame -> {
      frames.add(frame);
      return 1;
    });

    assertThat(frames).as("the hot set needs several chunks").hasSizeGreaterThan(1);
    assertThat(frames).allSatisfy(frame ->
      assertThat(frame.size()).as("a non-ASCII chunk must stay under 64 KiB").isLessThan(64 * 1024)
    );
  }
}
