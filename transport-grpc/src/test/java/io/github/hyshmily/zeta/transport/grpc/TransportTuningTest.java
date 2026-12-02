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
package io.github.hyshmily.zeta.transport.grpc;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.transport.TransportProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Tests for {@link TransportTuning}: what the deployment set, and what the permit derives to. */
class TransportTuningTest {

  @Test
  void defaultsBoundBothSessionQueuesAndPermitPingsBelowTheInterval() {
    TransportTuning tuning = TransportTuning.defaults();

    assertThat(tuning.outboundCapacity()).isEqualTo(256);
    assertThat(tuning.outboundQueueBytes()).isEqualTo(1024 * 1024);
    assertThat(tuning.flowControlWindowBytes()).isEqualTo(256 * 1024);
    assertThat(tuning.keepAliveMillis()).isEqualTo(30_000L);
    // A quarter-interval margin: a client pings from its last read, so its ping can arrive
    // slightly early relative to the server's receipt and must still be accepted.
    assertThat(tuning.permitKeepAliveMillis()).isEqualTo(22_500L);
    assertThat(tuning.permitKeepAliveMillis()).isLessThan(tuning.keepAliveMillis());
  }

  @Test
  void ofResolvesEveryPropertyAndDerivesThePermit() {
    TransportProperties grpc = new TransportProperties();
    grpc.setMaxInboundMessageBytes(2 * 1024 * 1024);
    grpc.setOutboundQueue(32);
    grpc.setOutboundQueueBytes(64 * 1024);
    grpc.setFlowControlWindow(128 * 1024);
    grpc.setKeepAliveTime(Duration.ofSeconds(10));
    grpc.setKeepAliveTimeout(Duration.ofSeconds(3));
    grpc.setKeepAliveWithoutCalls(false);

    TransportTuning tuning = TransportTuning.of(grpc);

    assertThat(tuning.maxInboundMessageBytes()).isEqualTo(2 * 1024 * 1024);
    assertThat(tuning.outboundCapacity()).isEqualTo(32);
    assertThat(tuning.outboundQueueBytes()).isEqualTo(64 * 1024);
    assertThat(tuning.flowControlWindowBytes()).isEqualTo(128 * 1024);
    assertThat(tuning.keepAliveMillis()).isEqualTo(10_000L);
    assertThat(tuning.keepAliveTimeoutMillis()).isEqualTo(3_000L);
    assertThat(tuning.keepAliveWithoutCalls()).isFalse();
    assertThat(tuning.permitKeepAliveMillis()).isEqualTo(7_500L);
  }

  @Test
  void aSubSecondIntervalStillKeepsThePermitBelowThePing() {
    TransportProperties grpc = new TransportProperties();
    grpc.setKeepAliveTime(Duration.ofMillis(200));

    // 200 - 50 = 150 ms: the permit stays below the interval instead of being clamped above it.
    assertThat(TransportTuning.of(grpc).permitKeepAliveMillis()).isEqualTo(150L);
    assertThat(TransportTuning.of(grpc).permitKeepAliveMillis()).isLessThan(200L);
  }

  @Test
  void aOneMillisecondIntervalYieldsAZeroPermitBelowThePing() {
    TransportProperties grpc = new TransportProperties();
    grpc.setKeepAliveTime(Duration.ofMillis(1));

    // The margin is at least one millisecond, so the permit cannot reach the interval itself.
    assertThat(TransportTuning.of(grpc).permitKeepAliveMillis()).isZero();
  }

  @Test
  void withFrameLimitsKeepsTheRestOfTheTuning() {
    TransportTuning tuned = TransportTuning.defaults().withFrameLimits(4096, 8);

    assertThat(tuned.maxInboundMessageBytes()).isEqualTo(4096);
    assertThat(tuned.outboundCapacity()).isEqualTo(8);
    assertThat(tuned.keepAliveMillis()).isEqualTo(TransportTuning.defaults().keepAliveMillis());
    assertThat(tuned.outboundQueueBytes()).isEqualTo(TransportTuning.defaults().outboundQueueBytes());
  }
}
