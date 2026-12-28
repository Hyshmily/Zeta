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
package io.github.hyshmily.zeta.heat;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pins the default {@link HeatPolicy#onHot} split between a fresh grant and a rebroadcast. */
@DisplayName("default hot key handler")
@ZetaUnitTest
class HotKeyHandlerTest {

  private static final HeatPolicy HANDLER = new HeatPolicy() {};

  @Test
  @DisplayName("a new grant on a live resident arms the renewal and loads nothing")
  void aNewGrantOnALiveResidentArmsTheRenewal() {
    HotContext context = context(true, true);

    HANDLER.onHot(context);

    verify(context).armKeepWarm();
    verify(context, never()).prewarm();
  }

  @Test
  @DisplayName("a new grant without a resident prewarms")
  void aNewGrantWithoutAResidentPrewarms() {
    HotContext context = context(true, false);

    HANDLER.onHot(context);

    verify(context).prewarm();
    verify(context, never()).armKeepWarm();
  }

  @Test
  @DisplayName("a rebroadcast over a live lease does nothing")
  void aRebroadcastOverALiveLeaseDoesNothing() {
    HotContext context = context(false, true);

    HANDLER.onHot(context);

    verify(context, never()).armKeepWarm();
    verify(context, never()).prewarm();
  }

  @Test
  @DisplayName("a rebroadcast with no resident must not cold-load the key")
  void aRebroadcastWithoutAResidentDoesNotColdLoad() {
    // The key expired under a live lease: a repeat broadcast is not a new heat event.
    HotContext context = context(false, false);

    HANDLER.onHot(context);

    verify(context, never()).armKeepWarm();
    verify(context, never()).prewarm();
  }

  /**
   * A snapshot repeats the whole hot set at once: loading every key on reconnect is a stampede, but
   * a resident that was read while disconnected still needs its renewal armed.
   */
  @Test
  @DisplayName("a snapshot grant with a live resident arms the renewal and loads nothing")
  void aSnapshotGrantWithALiveResidentArmsTheRenewal() {
    HotContext context = context(true, true, true);

    HANDLER.onHot(context);

    verify(context).armKeepWarm();
    verify(context, never()).prewarm();
  }

  @Test
  @DisplayName("a snapshot grant without a resident loads nothing")
  void aSnapshotGrantWithoutAResidentLoadsNothing() {
    HotContext context = context(true, false, true);

    HANDLER.onHot(context);

    verify(context, never()).armKeepWarm();
    verify(context, never()).prewarm();
  }

  private static HotContext context(boolean newlyHot, boolean liveEntry) {
    return context(newlyHot, liveEntry, false);
  }

  private static HotContext context(boolean newlyHot, boolean liveEntry, boolean fromSnapshot) {
    HotContext context = mock(HotContext.class);
    when(context.newlyHot()).thenReturn(newlyHot);
    when(context.hasLiveEntry()).thenReturn(liveEntry);
    when(context.fromSnapshot()).thenReturn(fromSnapshot);
    return context;
  }
}
