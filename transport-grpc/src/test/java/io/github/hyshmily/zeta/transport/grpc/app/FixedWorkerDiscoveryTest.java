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

import io.github.hyshmily.zeta.transport.TransportProperties;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The declared address is parsed once at startup, so the host form the channel resolver receives is
 * pinned here: an IPv6 literal keeps its address but loses the URI brackets.
 */
class FixedWorkerDiscoveryTest {

  @Test
  void stripsTheBracketsFromAnIpv6Literal() {
    FixedWorkerDiscovery discovery = new FixedWorkerDiscovery(List.of(worker("[::1]:9090")));

    assertThat(discovery.resolve()).containsExactly(new WorkerEndpoint("worker-1", "::1", 9090));
  }

  @Test
  void rejectsAnAddressWithoutAHostOrPort() {
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of(worker(":9090"))))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("host:port");
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of(worker("worker-1:"))))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("host:port");
  }

  /** The port range is the endpoint's contract, and a configured address still reaches it. */
  @Test
  void rejectsAnAddressWhosePortIsOutOfRange() {
    assertThatThrownBy(() -> new FixedWorkerDiscovery(List.of(worker("127.0.0.1:70000"))))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("port out of range");
  }

  private static TransportProperties.Worker worker(String address) {
    TransportProperties.Worker worker = new TransportProperties.Worker();
    worker.setNodeId("worker-1");
    worker.setAddress(address);
    return worker;
  }
}
