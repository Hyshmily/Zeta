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
package io.github.hyshmily.zeta;

import io.github.hyshmily.zeta.util.Internal;
import java.io.Serial;
import java.util.Objects;

/**
 * A read-path load was suppressed by protection machinery (breaker, per-load timeout,
 * executor saturation) and no hard-valid stale entry exists to fall back to.
 *
 * <p>Unlike "source returned null" (an empty read that is never cached), a suppression means the
 * data source was never consulted or never answered — mapping it to {@code null} would let 500s
 * masquerade as 404s. A suppression first serves a hard-valid stale entry when one exists;
 * otherwise it throws this exception. A <em>failed</em> load under an open breaker is a different
 * outcome: it returns a hard-valid stale entry when one exists and otherwise rethrows the original
 * load exception — never a {@code null} that would answer "no such key" for a source nobody asked.
 * Keeps its stack trace (a diagnostic, not hot-path control flow).
 */
public class ZetaSuppressedException extends RuntimeException {

  @Serial
  private static final long serialVersionUID = 1L;

  /** Which protection machinery suppressed the load. */
  public enum Reason {
    /** Circuit breaker open — the loader was never invoked. */
    BREAKER_OPEN,
    /** Reader exceeded the per-load timeout and was interrupted. */
    TIMEOUT,
    /** Executor saturated and rejected the load before any data-source call. */
    SATURATED,
  }

  /** Which protection machinery suppressed the load. */
  private final Reason reason;

  /** The key whose load was suppressed. */
  private final String key;

  /**
   * Creates a suppression failure for the given key and reason with a default diagnostic message.
   *
   * @param key    the key whose load was suppressed
   * @param reason the suppression reason
   */
  @Internal
  public ZetaSuppressedException(String key, Reason reason) {
    this(key, reason, "Load suppressed (" + reason + ") for key=" + key);
  }

  /**
   * Creates a suppression failure for the given key, reason, and diagnostic message.
   *
   * @param key     the key whose load was suppressed
   * @param reason  the suppression reason
   * @param message the diagnostic message
   */
  @Internal
  public ZetaSuppressedException(String key, Reason reason, String message) {
    super(Objects.requireNonNull(message, "message"));
    this.reason = Objects.requireNonNull(reason, "reason");
    this.key = Objects.requireNonNull(key, "key");
  }

  /**
   * Returns the key whose load was suppressed.
   *
   * @return the suppressed key
   */
  public String key() {
    return key;
  }

  /**
   * Returns which protection machinery suppressed the load.
   *
   * @return the suppression reason
   */
  public Reason reason() {
    return reason;
  }
}
