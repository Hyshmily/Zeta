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
package io.github.hyshmily.zeta.transport;

import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Test sink for the sync plane: keeps each encoded frame the publisher handed over, so a test decodes
 * exactly what a peer would receive.
 */
public final class RecordingSyncSink implements SyncSink {

  private final List<WireFrame> sent = new CopyOnWriteArrayList<>();

  @Override
  public int send(WireFrame frame) {
    sent.add(frame);
    return 1;
  }

  /** Returns every frame handed to the sink, in send order. */
  public List<WireFrame> sent() {
    return sent;
  }

  /** Returns the only frame handed to the sink. */
  public WireFrame only() {
    if (sent.size() != 1) {
      throw new IllegalStateException("expected exactly one send, got " + sent.size());
    }
    return sent.get(0);
  }

  /** Decodes one frame the way a peer without a tenant filter would. */
  public static WireCodec.DecodedSync decode(WireFrame frame) {
    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, app -> true, "");
    if (decoded == null) {
      throw new IllegalStateException("the sink recorded a frame a peer would drop: " + frame);
    }
    return decoded;
  }
}
