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
package io.github.hyshmily.zeta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for the {@link Zeta.Detector} view (pure queries) and the {@link Zeta#tag} feed family.
 */
@ZetaUnitTest
class DetectorAdminTest {

  private HotKeyCache hotKeyCache;
  private TopK appDetector;
  private HeatView heatView;
  private Zeta zeta;

  @BeforeEach
  void setUp() {
    hotKeyCache = mock(HotKeyCache.class);
    appDetector = mock(TopK.class);
    heatView = mock(HeatView.class);
    KeyPolicyStore policies = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
    zeta = new DefaultZeta(hotKeyCache, appDetector, null, policies, heatView);
  }

  @Test
  void detector_isLocalHot_shouldDelegateToHeatView() {
    when(heatView.isLocalHot("key1")).thenReturn(true);
    assertThat(zeta.detector().isLocalHot("key1")).isTrue();
    verify(heatView).isLocalHot("key1");
  }

  @Test
  void detector_feeds_shouldReachEngine() {
    zeta.detector().tag("k", Zeta.TagMode.DETECT_ONLY);
    verify(hotKeyCache).recordAccess("k", 1L, Zeta.TagMode.DETECT_ONLY);
  }

  @Test
  void detector_localTopKeys_shouldReturnDetectorItems() {
    when(appDetector.listTopN(3)).thenReturn(List.of(new Item("k", 42)));
    assertThat(zeta.detector().localTopKeys(3)).containsExactly(new TopKey("k", 42));
  }

  @Test
  void detector_localTopKeys_shouldRejectANegativeLimit() {
    assertThatThrownBy(() -> zeta.detector().localTopKeys(-1)).isInstanceOf(IllegalArgumentException.class);
    verify(appDetector, never()).listTopN(anyInt());
  }

  @Test
  void detector_localTopKeys_zero_shouldAnswerEmpty() {
    assertThat(zeta.detector().localTopKeys(0)).isEmpty();
    verify(appDetector, never()).listTopN(anyInt());
  }
}
