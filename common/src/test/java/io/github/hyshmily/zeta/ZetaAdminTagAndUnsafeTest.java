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

import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

@ZetaUnitTest
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ)
class ZetaAdminTagAndUnsafeTest {

  private ZetaFixture fixture;
  private Zeta zeta;

  @BeforeEach
  void setUp() {
    fixture = ZetaFixture.builder()
      .detectorProperties(props -> props.setMinCount(2))
      .build();
    zeta = fixture.zeta();
  }

  @AfterEach
  void tearDown() {
    fixture.close();
  }

  @Test
  void tagAndTagAllFeedDetectorAndValidateInputs() {
    zeta.tag("a");
    zeta.detector().tag("b", Zeta.TagMode.DETECT_ONLY);
    zeta.tag("c", 5L);
    zeta.detector().tag("d", 7L, Zeta.TagMode.REPORT_ONLY);
    zeta.detector().tagAll(List.of("e", "e", "f"), Zeta.TagMode.DETECT_ONLY);

    Map<String, Long> counts = new LinkedHashMap<>();
    counts.put("g", 2L);
    counts.put("h", 3L);
    zeta.detector().tagAll(counts, Zeta.TagMode.DETECT_ONLY);

    assertThat(zeta.detector().isLocalHot("h")).isTrue();
    assertThat(zeta.detector().localTopKeys(3)).extracting(TopKey::key).contains("h", "g", "e");

    assertThatThrownBy(() -> zeta.detector().tag(null, 1L, Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> zeta.detector().tag("k", 0L, Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> zeta.detector().tag("k", -1L, Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> zeta.detector().tag("k", 1L, null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.detector().tagAll(Map.of(), null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.detector().tagAll(Map.of("ok", 1L, " ", 2L), Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> zeta.detector().tagAll(Map.of("ok", 1L, "bad", 0L), Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );

    Map<String, Long> nullCount = new LinkedHashMap<>();
    nullCount.put("k", null);
    assertThatThrownBy(() -> zeta.detector().tagAll(nullCount, Zeta.TagMode.RECORD)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> zeta.detector().tagAll(Arrays.asList("a", null), Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void detectorQueriesHonorValidationAndPartialWiring() {
    assertThatThrownBy(() -> zeta.detector().isLocalHot(null)).isInstanceOf(IllegalArgumentException.class);
    assertThat(zeta.detector().localTopKeys(0)).isEmpty();
    assertThatThrownBy(() -> zeta.detector().localTopKeys(-1)).isInstanceOf(IllegalArgumentException.class);

    Zeta noDetector = new DefaultZeta(fixture.cache(), null, null, fixture.policyStore(), null);
    assertThat(noDetector.detector().localTopKeys(5)).isEmpty();
    zeta.put("k", "v");
    assertThat(noDetector.<String>peek("k")).isEqualTo("v");
  }

  @Test
  void clearAllUnsafeAndForgetDedupOperateOnEngineTable() {
    zeta.put("k1", "v1", PutPolicy.localOnly());
    zeta.put("k2", "v2", PutPolicy.localOnly());
    assertThat(zeta.unsafe().entries()).containsOnlyKeys("k1", "k2");
    assertThat(zeta.unsafe().entries().get("k1").value()).isEqualTo("v1");
    zeta.unsafe().cleanUp();

    zeta.clearAll(InvalidatePolicy.localOnly().withImmediate(true));
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k1")).isNull();
    assertThat(zeta.<String>peek("k2")).isNull();
    assertThat(fixture.syncSink().count()).isZero();

    zeta.unsafe().forgetDedup();
    zeta.unsafe().forgetDedup("k1");
    assertThatThrownBy(() -> zeta.unsafe().forgetDedup("k1", " ")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void statsAndZetaCacheStatsReportHitAndMissRates() {
    zeta.put("hit", "v");
    assertThat(zeta.<String>peek("hit")).isEqualTo("v");
    assertThat(zeta.<String>peek("miss")).isNull();
    ZetaCacheStats stats = zeta.stats();
    assertThat(stats.requestCount()).isGreaterThanOrEqualTo(0L);

    ZetaCacheStats empty = new ZetaCacheStats(0L, 0L, 1L, 0L);
    assertThat(empty.requestCount()).isZero();
    assertThat(empty.hitRate()).isZero();
    assertThat(empty.missRate()).isZero();

    ZetaCacheStats active = new ZetaCacheStats(3L, 1L, 2L, 5L);
    assertThat(active.requestCount()).isEqualTo(4L);
    assertThat(active.hitRate()).isEqualTo(0.75d);
    assertThat(active.missRate()).isEqualTo(0.25d);
  }
}
