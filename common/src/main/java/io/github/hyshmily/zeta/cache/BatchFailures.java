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
package io.github.hyshmily.zeta.cache;

import io.github.hyshmily.zeta.ZetaSuppressedException;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Collections;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.CompletionException;
import org.jspecify.annotations.Nullable;

/**
 * Accumulates per-key failures from a batch operation so all keys settle before throwing: keeps the
 * first failure as primary, promotes a fatal {@link Error} over a {@link RuntimeException},
 * deduplicates shared exception instances by identity, and attaches at most one
 * {@link ZetaSuppressedException} per {@link ZetaSuppressedException.Reason}.
 */
@Internal
public final class BatchFailures {

  private Throwable primary;
  private @Nullable Set<Throwable> attached;
  private @Nullable Set<ZetaSuppressedException.Reason> suppressedReasons;

  /**
   * Creates an accumulator with the first observed failure as primary.
   *
   * @param first the first failure (a {@link RuntimeException} or {@link Error})
   */
  public BatchFailures(Throwable first) {
    this.primary = first;
    if (first instanceof ZetaSuppressedException suppressed) {
      this.suppressedReasons = EnumSet.of(suppressed.reason());
    }
  }

  /**
   * Records one more failure, promoting it to primary only when it is a fatal {@link Error} and the
   * current primary is not; otherwise attaches it as suppressed unless deduplicated.
   *
   * @param next the next failure (a {@link RuntimeException} or {@link Error})
   */
  public void record(Throwable next) {
    if (next == primary) {
      return;
    }
    // Never bury a fatal Error as a suppressed exception beneath a RuntimeException.
    if (!(primary instanceof Error) && next instanceof Error) {
      Throwable previous = primary;
      primary = next;
      Set<Throwable> seen = ensureAttached();
      seen.add(primary);
      seen.add(previous);
      attachSuppressed(primary, previous);
      return;
    }
    if (next instanceof ZetaSuppressedException suppressed && !recordReason(suppressed.reason())) {
      return;
    }
    if (ensureAttached().add(next)) {
      attachSuppressed(primary, next);
    }
  }

  /**
   * Throws the surviving primary failure, wrapping a sneaky-thrown checked exception in
   * {@link CompletionException} so it is never lost or masked.
   */
  public void rethrow() {
    if (primary instanceof RuntimeException runtime) {
      throw runtime;
    }
    if (primary instanceof Error error) {
      throw error;
    }
    throw new CompletionException(primary);
  }

  private boolean recordReason(ZetaSuppressedException.Reason reason) {
    Set<ZetaSuppressedException.Reason> reasons = suppressedReasons;
    if (reasons == null) {
      reasons = EnumSet.noneOf(ZetaSuppressedException.Reason.class);
      suppressedReasons = reasons;
    }
    return reasons.add(reason);
  }

  private Set<Throwable> ensureAttached() {
    Set<Throwable> seen = attached;
    if (seen == null) {
      seen = Collections.newSetFromMap(new IdentityHashMap<>());
      seen.add(primary);
      attached = seen;
    }
    return seen;
  }

  private static void attachSuppressed(Throwable primary, Throwable secondary) {
    try {
      primary.addSuppressed(secondary);
    } catch (RuntimeException | Error ignored) {
      // Best-effort diagnostics: preserve the primary failure.
    }
  }
}
