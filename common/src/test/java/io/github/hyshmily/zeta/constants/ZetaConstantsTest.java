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
package io.github.hyshmily.zeta.constants;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The process-wide constants that are not part of a wire layout. */
class ZetaConstantsTest {

  @Test
  void shouldHaveExpectedThreadPrefixes() {
    assertThat(ZetaConstants.Threads.PREFIX_KEY).isEqualTo("zeta-");
    assertThat(ZetaConstants.Threads.PREFIX_SCHEDULER).isEqualTo("zeta-scheduler");
  }

  @Test
  void shouldHaveExpectedTopKIncrement() {
    assertThat(ZetaConstants.TOPK_INCR).isEqualTo(1);
  }

  @Test
  void shouldHaveExpectedNoSyncPublisherMessage() {
    assertThat(ZetaConstants.NO_SYNC_PUBLISHER_MESSAGE).isEqualTo("No sync publisher found, please enable zeta.sync");
  }
}
