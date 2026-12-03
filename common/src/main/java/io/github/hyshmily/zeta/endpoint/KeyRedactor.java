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
package io.github.hyshmily.zeta.endpoint;

import io.github.hyshmily.zeta.util.Internal;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.jspecify.annotations.Nullable;

/**
 * Renders a business key for a diagnostic surface: either verbatim, or as a process-local opaque
 * token.
 *
 * <p>The token is the first six bytes of {@code HMAC-SHA256(salt, key)} plus the key length, e.g.
 * {@code k#a9f31c0821bc(len=24)}. The salt is 256 random bits drawn once per process, so a token
 * cannot be reversed offline the way an unsalted digest of a phone number or a numeric id can, and
 * two occurrences of the same key inside one process render identically — a log line and an
 * actuator row stay comparable while the process lives, and stop being comparable after a restart.
 *
 * <p>One instance per policy: {@link #of(boolean)} returns a process-wide singleton, so every
 * endpoint and every caller of {@link #redact(String)} shares one salt. Instances are immutable and
 * thread-safe; the {@link Mac} is created per call, which costs nothing on an inspection path.
 */
@Internal
public final class KeyRedactor {

  /** Bytes of HMAC output kept in the token: 48 bits of a keyed digest. */
  private static final int KEPT_BYTES = 6;

  /** Bytes of per-process salt; 256 bits makes the keyed digest unguessable. */
  private static final int SALT_BYTES = 32;

  private static final String TOKEN_PREFIX = "k#";

  private static final String MAC_ALGORITHM = "HmacSHA256";

  private static final HexFormat HEX = HexFormat.of();

  private static final KeyRedactor REDACTING = new KeyRedactor(false);

  private static final KeyRedactor EXPOSING = new KeyRedactor(true);

  private final boolean exposeRawKeys;

  /** Null when raw keys are exposed: the exposing instance has no salt to hold. */
  private final @Nullable SecretKeySpec salt;

  /**
   * Returns the process-wide redactor for the configured policy.
   *
   * @param exposeRawKeys {@code true} to render keys verbatim, {@code false} to render tokens
   * @return the shared redactor for that policy
   */
  public static KeyRedactor of(boolean exposeRawKeys) {
    return exposeRawKeys ? EXPOSING : REDACTING;
  }

  private KeyRedactor(boolean exposeRawKeys) {
    this.exposeRawKeys = exposeRawKeys;
    if (exposeRawKeys) {
      this.salt = null;
      return;
    }
    byte[] bytes = new byte[SALT_BYTES];
    new SecureRandom().nextBytes(bytes);
    this.salt = new SecretKeySpec(bytes, MAC_ALGORITHM);
  }

  /**
   * Renders {@code key} under this redactor's policy.
   *
   * @param key the business key, or {@code null}
   * @return the key verbatim when raw exposure is on or the input is {@code null}, otherwise its
   *         process-local token
   */
  public @Nullable String redact(@Nullable String key) {
    if (key == null || exposeRawKeys) {
      return key;
    }
    SecretKeySpec keySpec = salt;
    if (keySpec == null) {
      return key;
    }
    try {
      Mac mac = Mac.getInstance(MAC_ALGORITHM);
      mac.init(keySpec);
      byte[] digest = mac.doFinal(key.getBytes(StandardCharsets.UTF_8));
      return TOKEN_PREFIX + HEX.formatHex(digest, 0, KEPT_BYTES) + "(len=" + key.length() + ')';
    } catch (java.security.GeneralSecurityException e) {
      // Every JDK ships HmacSHA256; a failure here means the runtime is unusable, and silently
      // returning the raw key would turn a broken JVM into a leak.
      throw new IllegalStateException("HmacSHA256 is unavailable", e);
    }
  }
}
