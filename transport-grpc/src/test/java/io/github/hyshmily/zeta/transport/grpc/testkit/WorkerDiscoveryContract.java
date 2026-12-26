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
package io.github.hyshmily.zeta.transport.grpc.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Contract mixin verifying {@link WorkerDiscovery} invariants: non-null results, immutable or
 * caller-isolated snapshots, repeatable reads, and non-throwing empty degradation on failure.
 */
public interface WorkerDiscoveryContract {
  /** Returns a discovery instance backed by valid Worker endpoints. */
  WorkerDiscovery validDiscovery();

  /**
   * Returns a discovery instance whose underlying source fails on lookup, or empty when the
   * implementation has no runtime failure source.
   */
  default Optional<WorkerDiscovery> failingDiscovery() {
    return Optional.empty();
  }

  @Test
  default void resolveNeverReturnsNull() {
    assertThat(validDiscovery().resolve()).isNotNull().doesNotContainNull();
  }

  @Test
  default void resolveReturnsImmutableOrIsolatedSnapshot() {
    WorkerDiscovery discovery = validDiscovery();
    List<WorkerEndpoint> first = discovery.resolve();
    List<WorkerEndpoint> baseline = List.copyOf(first);

    try {
      first.clear();
    } catch (UnsupportedOperationException expected) {
      assertThat(discovery.resolve()).containsExactlyElementsOf(baseline);
      return;
    }

    assertThat(discovery.resolve()).containsExactlyElementsOf(baseline);
  }

  @Test
  default void resolveHandlesRepeatedCallsCleanly() {
    WorkerDiscovery discovery = validDiscovery();
    List<WorkerEndpoint> first = discovery.resolve();
    List<WorkerEndpoint> second = discovery.resolve();

    assertThat(first).isNotNull().doesNotContainNull();
    assertThat(second).isNotNull().doesNotContainNull().containsExactlyInAnyOrderElementsOf(first);
  }

  @Test
  default void failingDiscoveryReturnsEmptyListWithoutThrowing() {
    Optional<WorkerDiscovery> failing = failingDiscovery();
    Assumptions.assumeTrue(failing.isPresent(), "Discovery implementation has no failing source");

    assertThatCode(() -> assertThat(failing.get().resolve()).isNotNull().isEmpty()).doesNotThrowAnyException();
  }
}
