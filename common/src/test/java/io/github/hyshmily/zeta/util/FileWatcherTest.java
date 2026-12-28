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
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Verifies {@link FileWatcher} content fingerprinting, swap handling, debouncing, resilience, and shutdown. */
@ZetaContractTest
class FileWatcherTest {

  @TempDir
  Path dir;

  @Test
  void rejectsInvalidConstructorArguments() throws IOException {
    Path file = dir.resolve("cert.pem");
    assertThatIllegalArgumentException().isThrownBy(() -> new FileWatcher(" ", List.of(file), () -> {}));
    assertThatIllegalArgumentException().isThrownBy(() -> new FileWatcher("t", List.of(), () -> {}));
    assertThatIllegalArgumentException().isThrownBy(() -> new FileWatcher("t", List.of(file), null));
    assertThatIllegalArgumentException().isThrownBy(() -> new FileWatcher("t", List.of(file), () -> {}, -1L, 100L));
    assertThatIllegalArgumentException().isThrownBy(() -> new FileWatcher("t", List.of(file), () -> {}, 0L, 0L));
  }

  @Test
  void directEditTriggersOnChangeAndIdenticalRewriteIsSuppressed() throws Exception {
    Path file = dir.resolve("cert.pem");
    Files.writeString(file, "v1", StandardCharsets.UTF_8);
    AtomicInteger calls = new AtomicInteger();

    try (FileWatcher watcher = new FileWatcher("direct", List.of(file), calls::incrementAndGet, 50L, 200L)) {
      watcher.start();

      // Rewriting identical content must not fire; atomic swap avoids Windows truncate-then-write 0-byte windows.
      atomicWrite(file, "v1");
      assertNoCallbackWithin(calls, 0, 250L);

      atomicWrite(file, "v2");
      Await.until(() -> calls.get() == 1, Duration.ofSeconds(5));

      atomicWrite(file, "v2");
      assertNoCallbackWithin(calls, 1, 250L);
    }
  }

  @Test
  void atomicRenameSwapTriggersReload() throws Exception {
    Path file = dir.resolve("cert.pem");
    Path tmp = dir.resolve("cert.pem.tmp");
    Files.writeString(file, "initial", StandardCharsets.UTF_8);
    AtomicInteger calls = new AtomicInteger();

    try (FileWatcher watcher = new FileWatcher("atomic", List.of(file), calls::incrementAndGet, 50L, 200L)) {
      watcher.start();
      Files.writeString(tmp, "rotated", StandardCharsets.UTF_8);
      Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

      Await.until(() -> calls.get() == 1, Duration.ofSeconds(5));
    }
  }

  @Test
  void k8sSymlinkSwapTriggersReload() throws Exception {
    Path rev1 = Files.createDirectory(dir.resolve("..rev1"));
    Path rev2 = Files.createDirectory(dir.resolve("..rev2"));
    Files.writeString(rev1.resolve("tls.crt"), "cert-1", StandardCharsets.UTF_8);
    Files.writeString(rev2.resolve("tls.crt"), "cert-2", StandardCharsets.UTF_8);

    Path dataLink = dir.resolve("..data");
    Path certLink = dir.resolve("tls.crt");
    try {
      Files.createSymbolicLink(dataLink, rev1);
      Files.createSymbolicLink(certLink, dataLink.resolve("tls.crt"));
    } catch (UnsupportedOperationException | IOException | SecurityException e) {
      Assumptions.abort("OS does not permit creating symbolic links: " + e.getMessage());
      return;
    }

    AtomicInteger calls = new AtomicInteger();
    try (FileWatcher watcher = new FileWatcher("symlink", List.of(certLink), calls::incrementAndGet, 50L, 200L)) {
      watcher.start();
      Path dataTmp = dir.resolve("..data_tmp");
      Files.createSymbolicLink(dataTmp, rev2);
      Files.move(dataTmp, dataLink, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

      Await.until(() -> calls.get() == 1, Duration.ofSeconds(5));
    }
  }

  @Test
  void burstWritesCoalesceInsideDebounceWindow() throws Exception {
    Path cert = dir.resolve("cert.pem");
    Path key = dir.resolve("key.pem");
    Files.writeString(cert, "c0", StandardCharsets.UTF_8);
    Files.writeString(key, "k0", StandardCharsets.UTF_8);
    AtomicInteger calls = new AtomicInteger();

    try (FileWatcher watcher = new FileWatcher("burst", List.of(cert, key), calls::incrementAndGet, 400L, 2_000L)) {
      watcher.start();
      for (int i = 1; i <= 5; i++) {
        Files.writeString(cert, "c" + i, StandardCharsets.UTF_8);
        Files.writeString(key, "k" + i, StandardCharsets.UTF_8);
      }

      Await.until(() -> calls.get() == 1, Duration.ofSeconds(5));
      assertNoCallbackWithin(calls, 1, 300L);
    }
  }

  @Test
  void partialOrMissingFilesWaitUntilAllFilesAreReadable() throws Exception {
    Path cert = dir.resolve("cert.pem");
    Path key = dir.resolve("key.pem");
    Files.writeString(cert, "c1", StandardCharsets.UTF_8);
    AtomicInteger calls = new AtomicInteger();

    try (FileWatcher watcher = new FileWatcher("partial", List.of(cert, key), calls::incrementAndGet, 50L, 150L)) {
      watcher.start();
      assertNoCallbackWithin(calls, 0, 250L);

      Files.writeString(key, "k1", StandardCharsets.UTF_8);
      Await.until(() -> calls.get() == 1, Duration.ofSeconds(5));

      // Deleting one file preserves the prior fingerprint and suppresses callbacks until restored.
      Files.delete(key);
      assertNoCallbackWithin(calls, 1, 250L);

      Files.writeString(key, "k1", StandardCharsets.UTF_8);
      assertNoCallbackWithin(calls, 1, 250L);

      Files.writeString(key, "k2", StandardCharsets.UTF_8);
      Await.until(() -> calls.get() == 2, Duration.ofSeconds(5));
    }
  }

  @Test
  void throwingCallbackDoesNotStopWatcherAndCloseStopsThread() throws Exception {
    Path file = dir.resolve("cert.pem");
    Files.writeString(file, "v1", StandardCharsets.UTF_8);
    AtomicInteger calls = new AtomicInteger();
    String threadNamePrefix = "zeta-file-watch-resilient-";

    FileWatcher watcher = new FileWatcher(
      "resilient",
      List.of(file),
      () -> {
        if (calls.incrementAndGet() == 1) {
          throw new IllegalStateException("boom");
        }
      },
      50L,
      150L
    );
    watcher.start();
    Await.until(() -> hasLiveThread(threadNamePrefix), Duration.ofSeconds(2));

    Files.writeString(file, "v2", StandardCharsets.UTF_8);
    Await.until(() -> calls.get() == 1, Duration.ofSeconds(5));

    Files.writeString(file, "v3", StandardCharsets.UTF_8);
    Await.until(() -> calls.get() == 2, Duration.ofSeconds(5));

    watcher.close();
    watcher.close();
    assertThat(hasLiveThread(threadNamePrefix)).isFalse();
  }

  @Test
  void seededWatcherFiresImmediatelyForFileCreatedOrEditedBeforeStart() throws Exception {
    Path missing = dir.resolve("late-rules.yml");
    Files.writeString(missing, "v1", StandardCharsets.UTF_8);
    AtomicInteger arrived = new AtomicInteger();
    try (FileWatcher watcher = FileWatcher.seeded("seeded-missing", List.of(missing), arrived::incrementAndGet, null)) {
      watcher.start();
      Await.until(() -> arrived.get() == 1, Duration.ofSeconds(5));
    }

    Path modified = dir.resolve("edited-rules.yml");
    byte[] initialBytes = "v1".getBytes(StandardCharsets.UTF_8);
    byte[] seed = FileWatcher.fingerprint(modified, initialBytes);
    Files.writeString(modified, "v1", StandardCharsets.UTF_8);
    AtomicInteger unchanged = new AtomicInteger();
    try (FileWatcher watcher = FileWatcher.seeded("seeded-same", List.of(modified), unchanged::incrementAndGet, seed)) {
      watcher.start();
      assertNoCallbackWithin(unchanged, 0, 250L);
    }

    Files.writeString(modified, "v2", StandardCharsets.UTF_8);
    AtomicInteger changed = new AtomicInteger();
    try (
      FileWatcher watcher = FileWatcher.seeded("seeded-changed", List.of(modified), changed::incrementAndGet, seed)
    ) {
      watcher.start();
      Await.until(() -> changed.get() == 1, Duration.ofSeconds(5));
    }
  }

  @Test
  void closeWithoutStartIsIdempotent() throws IOException {
    Path file = dir.resolve("cert.pem");
    FileWatcher watcher = new FileWatcher("unstarted", List.of(file), () -> {});
    watcher.close();
    watcher.close();
    watcher.start();
    assertThat(hasLiveThread("zeta-file-watch-unstarted-")).isFalse();
  }

  private static void atomicWrite(Path target, String content) throws IOException {
    Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
    Files.writeString(tmp, content, StandardCharsets.UTF_8);
    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
  }

  private static void assertNoCallbackWithin(
    AtomicInteger calls,
    int expected,
    long waitMs
  ) throws InterruptedException {
    CountDownLatch latch = new CountDownLatch(1);
    assertThat(latch.await(waitMs, TimeUnit.MILLISECONDS)).isFalse();
    assertThat(calls.get()).isEqualTo(expected);
  }

  private static boolean hasLiveThread(String prefix) {
    return Thread.getAllStackTraces()
      .keySet()
      .stream()
      .anyMatch(thread -> thread.isAlive() && thread.getName().startsWith(prefix));
  }
}
