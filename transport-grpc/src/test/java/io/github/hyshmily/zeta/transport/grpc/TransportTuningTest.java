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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.util.unit.DataSize;

/** Unit tests for {@link TransportTuning} resolution, invariants, and property bounds. */
@ZetaUnitTest
class TransportTuningTest {

  private static final Validator VALIDATOR = Validation.buildDefaultValidatorFactory().getValidator();

  @Test
  void defaultPropertiesUseInternalDefaultsAndCapPermitAt7500ms() {
    TransportTuning tuning = TransportTuning.of(new TransportProperties());

    assertThat(tuning.outboundCapacity()).isEqualTo(TransportProperties.DEFAULT_OUTBOUND_QUEUE);
    assertThat(tuning.outboundQueueBytes()).isEqualTo(TransportProperties.DEFAULT_OUTBOUND_QUEUE_BYTES);
    assertThat(tuning.flowControlWindowBytes()).isEqualTo(TransportProperties.DEFAULT_FLOW_CONTROL_WINDOW);
    assertThat(tuning.keepAliveMillis()).isEqualTo(30_000L);
    assertThat(tuning.keepAliveWithoutCalls()).isTrue();
    assertThat(tuning.permitKeepAliveMillis()).isEqualTo(7_500L);
    assertThat(tuning.batchLingerMillis()).isEqualTo(TransportProperties.DEFAULT_BATCH_LINGER.toMillis());
  }

  @Test
  void ofResolvesConfigurablePropertiesAndCapsPermitForRollingUpgrades() {
    TransportProperties properties = new TransportProperties();
    properties.setMaxFrameSize(DataSize.ofMegabytes(2));
    properties.setKeepAliveTime(Duration.ofSeconds(60));
    properties.setKeepAliveTimeout(Duration.ofSeconds(3));
    properties.setBatchLinger(Duration.ofMillis(5));

    TransportTuning tuning = TransportTuning.of(properties);

    assertThat(tuning.maxInboundMessageBytes()).isEqualTo(2 * 1024 * 1024);
    assertThat(tuning.keepAliveMillis()).isEqualTo(60_000L);
    assertThat(tuning.keepAliveTimeoutMillis()).isEqualTo(3_000L);
    assertThat(tuning.keepAliveWithoutCalls()).isTrue();
    assertThat(tuning.permitKeepAliveMillis()).isEqualTo(7_500L);
    assertThat(tuning.batchLingerMillis()).isEqualTo(5L);
  }

  @Test
  void permitNeverReachesMinimumInterval() {
    TransportProperties properties = new TransportProperties();
    properties.setKeepAliveTime(Duration.ofSeconds(10));

    assertThat(TransportTuning.of(properties).permitKeepAliveMillis()).isEqualTo(7_500L).isLessThan(10_000L);
  }

  @Test
  void recordRejectsOutOfBoundsValues() {
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 30_000L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, -1L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(512, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 7_500L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(WireFrame.MAX_FRAME_BYTES + 1, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 7_500L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 0, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 7_500L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 512, 256 * 1024, 30_000L, 10_000L, true, 7_500L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 65_534, 30_000L, 10_000L, true, 7_500L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 9_999L, 10_000L, true, 7_500L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 9L, true, 7_500L, 0L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 7_500L, -1L)
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 7_500L, 101L)
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void pingIntervalAndTimeoutBelowNettyFloorsAreRejectedByBeanValidation() {
    TransportProperties properties = new TransportProperties();
    properties.setKeepAliveTime(Duration.ofMillis(400));
    Set<ConstraintViolation<TransportProperties>> intervalViolations = VALIDATOR.validate(properties);
    assertThat(intervalViolations)
      .extracting(violation -> violation.getPropertyPath().toString())
      .contains("keepAliveTimeValid");

    TransportProperties badTimeout = new TransportProperties();
    badTimeout.setKeepAliveTimeout(Duration.ofMillis(1));
    Set<ConstraintViolation<TransportProperties>> timeoutViolations = VALIDATOR.validate(badTimeout);
    assertThat(timeoutViolations)
      .extracting(violation -> violation.getPropertyPath().toString())
      .contains("keepAliveTimeoutValid");
  }
}
