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
package io.github.hyshmily.zeta.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Durability contract of a self-healed node id: a heal survives a restart, and every failure mode
 * (foreign file, malformed file, out-of-range value, unwritable directory) falls back to derivation
 * instead of failing startup.
 */
class NodeIdStoreTest {

  @TempDir
  Path stateDir;

  /** The id this instance would get without any state file. */
  private static long derived(String instanceId) {
    return NodeIdentity.resolve(instanceId, null).nodeId();
  }

  /** The file a given instance owns inside {@link #stateDir}. */
  private Path fileOf(String instanceId) {
    return new NodeIdStore(stateDir, instanceId).file();
  }

  @Test
  void healedIdIsRestoredOnTheNextBoot() throws IOException {
    NodeIdentity first = NodeIdentity.resolve("inst-a", null, stateDir);
    first.reassignNodeId(517);

    assertThat(Files.readString(fileOf("inst-a"), StandardCharsets.UTF_8))
      .contains("instanceId=inst-a")
      .contains("nodeId=517");

    assertThat(NodeIdentity.resolve("inst-a", null, stateDir).nodeId())
      .as("a restart must come back on the healed id, not the derived one")
      .isEqualTo(517);
  }

  @Test
  void twoInstancesShareOneDirectoryWithoutClobbering() {
    NodeIdentity.resolve("inst-a", null, stateDir).reassignNodeId(517);
    NodeIdentity.resolve("inst-b", null, stateDir).reassignNodeId(600);

    assertThat(fileOf("inst-a")).isNotEqualTo(fileOf("inst-b"));
    assertThat(NodeIdentity.resolve("inst-a", null, stateDir).nodeId()).isEqualTo(517);
    assertThat(NodeIdentity.resolve("inst-b", null, stateDir).nodeId()).isEqualTo(600);
  }

  @Test
  void unparseableStateFallsBackToDerivation() throws IOException {
    Files.writeString(fileOf("inst-a"), "instanceId=inst-a\nnodeId=not-a-number\n");

    assertThat(NodeIdentity.resolve("inst-a", null, stateDir).nodeId()).isEqualTo(derived("inst-a"));
  }

  @Test
  void outOfRangeStateFallsBackToDerivation() throws IOException {
    Files.writeString(fileOf("inst-a"), "instanceId=inst-a\nnodeId=2000\n");

    assertThat(NodeIdentity.resolve("inst-a", null, stateDir).nodeId()).isEqualTo(derived("inst-a"));
  }

  @Test
  void recordNamingAnotherInstanceIsIgnored() throws IOException {
    // A directory copied from another deployment hands over its file name but not its identity.
    Files.writeString(fileOf("inst-a"), "instanceId=somebody-else\nnodeId=517\n");

    assertThat(NodeIdentity.resolve("inst-a", null, stateDir).nodeId())
      .as("the instance id inside the record is the authority, not the file name")
      .isEqualTo(derived("inst-a"));
  }

  @Test
  void configuredNodeIdWinsOverTheStateFile() {
    NodeIdentity.resolve("inst-a", null, stateDir).reassignNodeId(517);

    assertThat(NodeIdentity.resolve("inst-a", 42, stateDir).nodeId())
      .as("an operator-pinned id must not be overridden by a stale heal")
      .isEqualTo(42);
  }

  @Test
  void autoInstanceIdWritesNoStateFile() {
    NodeIdentity auto = NodeIdentity.resolve(null, null, stateDir);
    auto.reassignNodeId(517);

    assertThat(auto.nodeId()).isEqualTo(517);
    assertThat(List.of(stateDir.toFile().list()))
      .as("an auto instance id rotates per boot, so there is nothing stable to key a file on")
      .isEmpty();
  }

  @Test
  void blankDirectoryPathDisablesPersistence() {
    assertThat(NodeIdStore.open(Path.of(""), "inst-a")).as("a blank property must not write into the CWD").isNull();
    assertThat(NodeIdStore.open(null, "inst-a")).isNull();
    assertThat(NodeIdStore.open(stateDir, "inst-a")).isNotNull();
  }

  @Test
  void unwritableDirectoryKeepsTheIdInMemory() throws IOException {
    // A regular file where the state directory belongs fails every write by construction, on every
    // platform and for root too — unlike a permission bit, which Windows ignores entirely.
    Path occupied = stateDir.resolve("occupied");
    Files.writeString(occupied, "not a directory");

    NodeIdentity identity = NodeIdentity.resolve("inst-a", null, occupied);
    assertThat(identity.nodeId()).isEqualTo(derived("inst-a"));

    assertThatCode(() -> identity.reassignNodeId(517)).doesNotThrowAnyException();
    assertThat(identity.nodeId()).isEqualTo(517);

    // Read the failure back through the store rather than asserting the path doesNotExist(): on POSIX
    // a path whose parent is a regular file answers ENOTDIR, and doesNotExist() is false for every
    // unreadable path, not only for a missing one — it would fail only off Windows.
    assertThat(new NodeIdStore(occupied, "inst-a").load())
      .as("a failed write must leave no record the next boot could read")
      .isEmpty();
    assertThat(occupied).as("the planted file must survive intact").hasContent("not a directory");
  }
}
