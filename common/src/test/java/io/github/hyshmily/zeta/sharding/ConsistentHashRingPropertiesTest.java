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
package io.github.hyshmily.zeta.sharding;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tag;
import net.jqwik.api.constraints.IntRange;

/** Property-based determinism, membership, minimal-remapping, and empty-ring invariants for {@link ConsistentHashRing}. */
@Tag("unit")
class ConsistentHashRingPropertiesTest {

  @Property(tries = 150)
  void lookupsAreDeterministicAndIndependentOfRebuildOrder(
    @ForAll @IntRange(min = 1, max = 32) int vnodes,
    @ForAll("nodeSet") Set<String> nodes,
    @ForAll("keyList40") List<String> keys,
    @ForAll long shuffleSeed
  ) {
    List<String> shuffled = new ArrayList<>(nodes);
    SplittableRandom rng = new SplittableRandom(shuffleSeed);
    for (int i = shuffled.size() - 1; i > 0; i--) {
      int j = rng.nextInt(i + 1);
      String tmp = shuffled.get(i);
      shuffled.set(i, shuffled.get(j));
      shuffled.set(j, tmp);
    }
    ConsistentHashRing first = new ConsistentHashRing(vnodes);
    ConsistentHashRing second = new ConsistentHashRing(vnodes);
    first.rebuild(nodes);
    second.rebuild(new LinkedHashSet<>(shuffled));

    for (String key : keys) {
      String owner = first.locateNode(key);
      assertThat(owner).isNotNull().isIn(nodes);
      assertThat(second.locateNode(key)).isEqualTo(owner);
      assertThat(first.locateNode(key, node -> true)).isEqualTo(owner);
    }
  }

  @Property(tries = 150)
  void removingOneNodeRemapsOnlyKeysOwnedByThatNode(
    @ForAll @IntRange(min = 1, max = 32) int vnodes,
    @ForAll("multiNodeSet") Set<String> nodes,
    @ForAll @IntRange(min = 0, max = 100) int removePick,
    @ForAll("keyList64") List<String> keys
  ) {
    List<String> ordered = new ArrayList<>(nodes);
    String removed = ordered.get(removePick % ordered.size());
    Set<String> remaining = new LinkedHashSet<>(nodes);
    remaining.remove(removed);

    ConsistentHashRing before = new ConsistentHashRing(vnodes);
    ConsistentHashRing after = new ConsistentHashRing(vnodes);
    before.rebuild(nodes);
    after.rebuild(remaining);

    for (String key : keys) {
      String oldOwner = before.locateNode(key);
      String newOwner = after.locateNode(key);
      assertThat(newOwner).isNotNull().isIn(remaining);
      if (!removed.equals(oldOwner)) {
        assertThat(newOwner)
          .as("key=%s surviving owner must not move when %s leaves", key, removed)
          .isEqualTo(oldOwner);
      }
      assertThat(before.locateNode(key, remaining::contains)).isEqualTo(newOwner);
    }
  }

  @Property(tries = 100)
  void emptyRingAndAllDeadPredicateReturnNull(
    @ForAll @IntRange(min = 1, max = 32) int vnodes,
    @ForAll("nodeSet") Set<String> nodes,
    @ForAll("key") String key
  ) {
    ConsistentHashRing ring = new ConsistentHashRing(vnodes);
    assertThat(ring.locateNode(key)).isNull();
    assertThat(ring.locateNode(key, node -> true)).isNull();

    ring.rebuild(nodes);
    assertThat(ring.locateNode(key, node -> false)).isNull();

    ring.rebuild(Set.of());
    assertThat(ring.locateNode(key)).isNull();
    assertThat(ring.getNodes()).isEmpty();
  }

  @Property(tries = 80)
  void predicateLookupsAlwaysResolveToLiveSubset(
    @ForAll @IntRange(min = 1, max = 32) int vnodes,
    @ForAll("multiNodeSet") Set<String> nodes,
    @ForAll("keyList40") List<String> keys,
    @ForAll long seed
  ) {
    SplittableRandom rng = new SplittableRandom(seed);
    Set<String> alive = new LinkedHashSet<>();
    for (String node : nodes) {
      if (rng.nextBoolean()) {
        alive.add(node);
      }
    }
    ConsistentHashRing ring = new ConsistentHashRing(vnodes);
    ring.rebuild(nodes);

    for (String key : keys) {
      String owner = ring.locateNode(key, alive::contains);
      if (alive.isEmpty()) {
        assertThat(owner).isNull();
      } else {
        assertThat(owner).isNotNull().isIn(alive);
      }
    }
  }

  @Provide
  Arbitrary<Set<String>> nodeSet() {
    return Arbitraries.strings()
      .alpha()
      .numeric()
      .withChars('-', '_')
      .ofMinLength(1)
      .ofMaxLength(16)
      .set()
      .ofMinSize(1)
      .ofMaxSize(8);
  }

  @Provide
  Arbitrary<Set<String>> multiNodeSet() {
    return Arbitraries.strings()
      .alpha()
      .numeric()
      .withChars('-', '_')
      .ofMinLength(1)
      .ofMaxLength(16)
      .set()
      .ofMinSize(2)
      .ofMaxSize(8);
  }

  @Provide
  Arbitrary<String> key() {
    return Arbitraries.strings()
      .ascii()
      .ofMinLength(1)
      .ofMaxLength(32)
      .filter(s -> !s.isBlank());
  }

  @Provide
  Arbitrary<List<String>> keyList40() {
    return key().list().ofMinSize(1).ofMaxSize(40);
  }

  @Provide
  Arbitrary<List<String>> keyList64() {
    return key().list().ofMinSize(1).ofMaxSize(64);
  }
}
