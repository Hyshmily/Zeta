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
package io.github.hyshmily.zeta.hotkeydetector.heavykeeper;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** Tests expelled-queue overflow drops and warning emission on decay and admission eviction. */
@ZetaContractTest
class HeavyKeeperExpelledQueueTest {

  private static ListAppender<ILoggingEvent> attachAppender(Logger logger) {
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    return appender;
  }

  @Test
  void decayDropIntoFullQueueLogsWarningAndRemovesMembers() {
    Logger logger = (Logger) LoggerFactory.getLogger(HeavyKeeper.class);
    ListAppender<ILoggingEvent> appender = attachAppender(logger);
    try {
      HeavyKeeper hk = new HeavyKeeper(2, 1_024, 4, 0.9, 1, 1, 3, false);
      hk.ingestBatch(Map.of("a", 1L, "b", 1L));
      assertThat(hk.expelled().offer(new Item("dummy", 1L))).isTrue();
      for (int i = 0; i < 5; i++) {
        hk.fading();
      }
      assertThat(hk.estimatedSize()).isZero();
      assertThat(hk.expelled()).containsExactly(new Item("dummy", 1L));
      assertThat(appender.list).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getFormattedMessage()).contains("Failed to offer");
      });
    } finally {
      logger.detachAppender(appender);
    }
  }

  @Test
  void admissionEvictIntoFullQueueLogsWarningAndReplacesMember() {
    Logger logger = (Logger) LoggerFactory.getLogger(HeavyKeeper.class);
    ListAppender<ILoggingEvent> appender = attachAppender(logger);
    try {
      HeavyKeeper hk = new HeavyKeeper(1, 1_024, 4, 0.9, 1, 1, 3, false);
      assertThat(hk.addDirect("a", 10).isHotKey()).isTrue();
      assertThat(hk.expelled().offer(new Item("dummy", 1L))).isTrue();

      AddResult result = hk.addDirect("b", 20);
      assertThat(result.isHotKey()).isTrue();
      assertThat(result.expelledKey()).isEqualTo("a");
      assertThat(hk.list()).extracting(Item::key).containsExactly("b");
      assertThat(hk.expelled()).containsExactly(new Item("dummy", 1L));
      assertThat(appender.list).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getFormattedMessage()).contains("Failed to offer");
      });
    } finally {
      logger.detachAppender(appender);
    }
  }
}
