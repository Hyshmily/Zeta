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
package io.github.hyshmily.zeta.exception;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.exception.ZetaSuppressedException.Reason;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class ZetaSuppressedExceptionTest {

  @ParameterizedTest
  @EnumSource(Reason.class)
  void exposesKeyAndReasonForEverySuppressionReason(Reason reason) {
    ZetaSuppressedException ex = new ZetaSuppressedException("user:42", reason);

    assertThat(ex.key()).isEqualTo("user:42");
    assertThat(ex.reason()).isEqualTo(reason);
    assertThat(ex.getMessage()).contains("user:42").contains(reason.name());
  }

  @Test
  void preservesCustomMessageAndRejectsNullArguments() {
    ZetaSuppressedException custom = new ZetaSuppressedException("k", Reason.TIMEOUT, "custom diagnostic");

    assertThat(custom.key()).isEqualTo("k");
    assertThat(custom.reason()).isEqualTo(Reason.TIMEOUT);
    assertThat(custom.getMessage()).isEqualTo("custom diagnostic");

    assertThatThrownBy(() -> new ZetaSuppressedException(null, Reason.BREAKER_OPEN)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> new ZetaSuppressedException("k", null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new ZetaSuppressedException("k", Reason.EXECUTOR_SATURATED, null)).isInstanceOf(
      NullPointerException.class
    );
  }
}
