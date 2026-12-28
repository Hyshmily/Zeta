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
package io.github.hyshmily.zeta.sync;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Tests for {@link CacheSyncProperties} defaults, constants, and setters. */
@ZetaUnitTest
class CacheSyncPropertiesTest {

  @Test
  void shouldHaveDefaultValuesAndConstants() {
    CacheSyncProperties props = new CacheSyncProperties();
    assertThat(props.getEnabled()).isNull();
    assertThat(props.flushDelayMillis()).isEqualTo(50L);
    assertThat(props.jitterMillis()).isEqualTo(50L);
    assertThat(CacheSyncProperties.DEDUP_WINDOW_MS).isEqualTo(10_000L);
    assertThat(CacheSyncProperties.DEDUP_MAX_SIZE).isEqualTo(10_000);
    assertThat(CacheSyncProperties.SCHEDULER_POOL_SIZE).isEqualTo(6);
    assertThat(CacheSyncProperties.MAX_PENDING_UNITS).isEqualTo(50_000);
  }

  @Test
  void shouldAllowSettingValues() {
    CacheSyncProperties props = new CacheSyncProperties();
    props.setEnabled(true);
    props.setFlushDelay(Duration.ofMillis(25));
    props.setJitter(Duration.ofMillis(200));
    assertThat(props.getEnabled()).isTrue();
    assertThat(props.flushDelayMillis()).isEqualTo(25L);
    assertThat(props.jitterMillis()).isEqualTo(200L);
  }
}
