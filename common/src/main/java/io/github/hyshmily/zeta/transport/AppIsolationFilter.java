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

import io.github.hyshmily.zeta.util.Internal;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

/**
 * Tenant gate shared by the sync and decision listeners.
 *
 * <p>A message is foreign whenever this instance declares a non-blank application name and the
 * sender did not declare that same name. A sender that declares nothing is foreign too: an
 * unlabelled frame cannot be proven to belong to this tenant, and accepting it let a peer that
 * omits the header bypass isolation entirely — the one hole a tenant gate exists to close.
 *
 * <p>Thread-safe: the counters are atomic and the last observed name is volatile, so both listeners
 * and the actuator can read them from any thread.
 */
@Internal
public final class AppIsolationFilter {

  /** Cumulative foreign-application messages dropped since startup. */
  private final AtomicLong foreignDropCounter = new AtomicLong();

  /** Normalized local application name, or {@code null} when isolation is disabled. */
  private final @Nullable String appName;

  /** Most recently observed foreign sender name, paired with {@link #foreignDropCounter}. */
  private volatile @Nullable String lastForeignApp;

  /**
   * Creates a gate, normalizing a blank name to {@code null} so a disabled instance short-circuits
   * on a single reference check.
   *
   * @param appName this application's name, or {@code null}/blank to disable filtering
   */
  public AppIsolationFilter(@Nullable String appName) {
    this.appName = (appName != null && !appName.isBlank()) ? appName : null;
  }

  /**
   * Checks whether a sender belongs to another application; if so, records the drop and logs it at
   * DEBUG.
   *
   * @param senderApp the sender's declared application name, or {@code null} when it declared none
   * @param logger    the calling listener's logger
   * @param planeLabel descriptive plane label (e.g. {@code "sync message"}, {@code "worker decision"})
   * @return {@code true} when the message is foreign and must be dropped
   */
  public boolean dropIfForeign(@Nullable String senderApp, Logger logger, String planeLabel) {
    String localApp = this.appName;
    if (localApp == null || localApp.equals(senderApp)) {
      return false;
    }
    String reportedSender = (senderApp != null && !senderApp.isBlank()) ? senderApp : "<unlabelled>";
    lastForeignApp = reportedSender;
    foreignDropCounter.incrementAndGet();
    logger.debug(
      "Dropped {} from another application: senderApp={}, localApp={} (check zeta.app-name)",
      planeLabel,
      reportedSender,
      localApp
    );
    return true;
  }

  /**
   * Returns a reusable predicate matching sender application names belonging to this tenant and
   * recording foreign drops at DEBUG.
   *
   * @param logger     the calling listener's logger
   * @param planeLabel descriptive plane label (e.g. {@code "sync message"}, {@code "worker decision"})
   * @return predicate returning {@code true} only for frames belonging to this tenant
   */
  public Predicate<@Nullable String> acceptor(Logger logger, String planeLabel) {
    return senderApp -> !dropIfForeign(senderApp, logger, planeLabel);
  }

  /** Returns the cumulative count of foreign-application messages dropped since startup. */
  public long drops() {
    return foreignDropCounter.get();
  }

  /** Returns the most recently observed foreign sender name, or {@code null}. */
  public @Nullable String lastForeignApp() {
    return lastForeignApp;
  }
}
