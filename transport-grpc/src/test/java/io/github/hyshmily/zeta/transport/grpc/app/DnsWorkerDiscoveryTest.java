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

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests the SRV-to-endpoint translation with a fixed record set: the node id is the pod's first DNS
 * label, the port comes from the record, duplicates collapse, malformed records are skipped rather
 * than fatal, and a failed lookup keeps the caller running by returning an empty list.
 */
class DnsWorkerDiscoveryTest {

  /** A lookup whose answer the test rewrites between calls. */
  private static final class ScriptedLookup implements DnsWorkerDiscovery.Lookup {

    private List<String> answer = new ArrayList<>();
    private String queried;

    @Override
    public List<String> lookup(String name) {
      queried = name;
      return answer;
    }
  }

  @Test
  void recordsBecomeEndpointsSortedByNodeId() {
    ScriptedLookup lookup = new ScriptedLookup();
    lookup.answer = List.of(
      "0 100 9090 zeta-worker-1.zeta-worker.order.svc.cluster.local.",
      "0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local."
    );

    List<WorkerEndpoint> endpoints = new DnsWorkerDiscovery(
      "zeta-worker.order.svc.cluster.local.",
      "stream",
      lookup
    ).resolve();

    assertThat(endpoints).hasSize(2);
    assertThat(endpoints.get(0).nodeId()).isEqualTo("zeta-worker-0");
    assertThat(endpoints.get(1).nodeId()).isEqualTo("zeta-worker-1");
    // The query name carries the port name and the trailing dot of the service is dropped.
    assertThat(lookup.queried).isEqualTo("_stream._tcp.zeta-worker.order.svc.cluster.local");
    assertThat(endpoints.get(0).host()).isEqualTo("zeta-worker-0.zeta-worker.order.svc.cluster.local");
    assertThat(endpoints.get(0).port()).isEqualTo(9090);
  }

  @Test
  void aRepeatedTargetIsOnePodNotTwo() {
    ScriptedLookup lookup = new ScriptedLookup();
    lookup.answer = List.of(
      "0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local.",
      "0 50 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local."
    );

    assertThat(new DnsWorkerDiscovery("zeta-worker", "stream", lookup).resolve()).hasSize(1);
  }

  @Test
  void malformedRecordsAreSkippedWithoutFailingTheBatch() {
    ScriptedLookup lookup = new ScriptedLookup();
    lookup.answer = List.of(
      "not a srv record",
      "0 100 9090 bare-host-without-a-node-label",
      "0 100 not-a-port zeta-worker-0.zeta-worker.order.svc.cluster.local.",
      "0 100 9090 zeta-worker-0.zeta-worker.order.svc.cluster.local."
    );

    List<WorkerEndpoint> endpoints = new DnsWorkerDiscovery("zeta-worker", "stream", lookup).resolve();

    assertThat(endpoints).hasSize(1);
    assertThat(endpoints.get(0).nodeId()).isEqualTo("zeta-worker-0");
  }

  @Test
  void aFailingLookupKeepsTheCallerRunning() {
    DnsWorkerDiscovery.Lookup failing = name -> {
      throw new IllegalStateException("nameserver unreachable");
    };

    assertThat(new DnsWorkerDiscovery("zeta-worker", "stream", failing).resolve()).isEmpty();
  }

  @Test
  void anEmptyAnswerIsAnEmptyList() {
    assertThat(new DnsWorkerDiscovery("zeta-worker", "stream", name -> List.of()).resolve()).isEmpty();
  }

  @Test
  void aBlankServiceOrPortNameIsRejectedAtConstruction() {
    assertThatThrownBy(() -> new DnsWorkerDiscovery(" ", "stream"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("service");
    assertThatThrownBy(() -> new DnsWorkerDiscovery("zeta-worker", " "))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("portName");
  }
}
