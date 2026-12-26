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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Verifies validation/trimming on {@link WorkerEndpoint} and default methods on {@link WorkerDiscovery}. */
@ZetaUnitTest
class WorkerDiscoveryTest {

  @Test
  void endpointTrimsHostAndEnforcesPortBounds() {
    WorkerEndpoint endpoint = new WorkerEndpoint("  worker-1.local  ", 9090);
    assertThat(endpoint.host()).isEqualTo("worker-1.local");
    assertThat(endpoint.port()).isEqualTo(9090);
    assertThat(new WorkerEndpoint("w", 1).port()).isEqualTo(1);
    assertThat(new WorkerEndpoint("w", 65_535).port()).isEqualTo(65_535);

    assertThatIllegalArgumentException().isThrownBy(() -> new WorkerEndpoint(null, 9090));
    assertThatIllegalArgumentException().isThrownBy(() -> new WorkerEndpoint("   ", 9090));
    assertThatIllegalArgumentException().isThrownBy(() -> new WorkerEndpoint("w", 0));
    assertThatIllegalArgumentException().isThrownBy(() -> new WorkerEndpoint("w", 65_536));
  }

  @Test
  void discoveryDefaultsToDynamicWithNoOpSubscription() throws Exception {
    WorkerDiscovery discovery = () -> List.of(new WorkerEndpoint("worker-1", 9090));
    assertThat(discovery.isDynamic()).isTrue();
    assertThat(discovery.resolve()).containsExactly(new WorkerEndpoint("worker-1", 9090));
    try (AutoCloseable subscription = discovery.subscribe(() -> {})) {
      assertThat(subscription).isNotNull();
    }
  }
}
