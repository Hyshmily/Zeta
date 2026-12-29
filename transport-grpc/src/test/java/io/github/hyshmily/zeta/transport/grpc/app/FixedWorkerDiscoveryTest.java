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
package io.github.hyshmily.zeta.transport.grpc.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.testkit.WorkerDiscoveryContract;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Unit and contract tests for {@link FixedWorkerDiscovery}. */
@ZetaUnitTest
class FixedWorkerDiscoveryTest implements WorkerDiscoveryContract {

  @Override
  public WorkerDiscovery validDiscovery() {
    return new FixedWorkerDiscovery(List.of("127.0.0.1:9090", "[::1]:9091"));
  }

  @Test
  void defaultsOmittedPortAndStripsBracketsFromIpv6Literal() {
    FixedWorkerDiscovery discovery = new FixedWorkerDiscovery(List.of("localhost", "[::1]", "[::1]:9091"));

    assertThat(discovery.isDynamic()).isFalse();
    assertThat(discovery.resolve()).containsExactly(
      new WorkerEndpoint("localhost", 9090),
      new WorkerEndpoint("::1", 9090),
      new WorkerEndpoint("::1", 9091)
    );

    FixedWorkerDiscovery customPort = new FixedWorkerDiscovery(List.of("worker-a", "[::1]", "worker-b:9099"), 19090);
    assertThat(customPort.resolve()).containsExactly(
      new WorkerEndpoint("worker-a", 19090),
      new WorkerEndpoint("::1", 19090),
      new WorkerEndpoint("worker-b", 9099)
    );
  }

  @Test
  void rejectsAddressWithoutHostOrPortOrBlank() {
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("blank");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of(":9090")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("host or host:port");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("worker-1:")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("host or host:port");
  }

  @Test
  void rejectsUnbracketedIpv6AndNonNumericOrOutOfRangePort() {
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("::1:9090")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("bracketed");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("[::1]extra")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("bracketed");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("127.0.0.1:abc")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("must be in [1, 65535]");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("127.0.0.1:70000")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("must be in [1, 65535]");
  }

  @Test
  void rejectsBlankOrDuplicateAddressesIncludingDefaultedPort() {
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of(" ")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("blank");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("127.0.0.1:9090", "127.0.0.1:9090")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("more than once");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of("localhost", "localhost:9090")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("more than once");
  }
}
