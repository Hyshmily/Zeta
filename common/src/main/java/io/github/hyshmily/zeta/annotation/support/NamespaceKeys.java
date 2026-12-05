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
package io.github.hyshmily.zeta.annotation.support;

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.policy.KeyFormat;
import io.github.hyshmily.zeta.util.Internal;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.jspecify.annotations.Nullable;

/**
 * The one source of each namespace's physical key format.
 *
 * <p>The format is fixed by configuration — {@code zeta.local.key-formats.<namespace>} over
 * {@code zeta.local.key-format} — before any bean is proxied, so a namespace cannot be claimed by
 * two declaration layers and no scan can change a format another scan already observed. The
 * registry is therefore immutable: every lookup resolves to the configured format or the global
 * default, and the resolved {@link KeyEncoding} is cached per namespace.
 */
@Internal
public final class NamespaceKeys {

  private final KeyFormat defaultFormat;
  private final Map<String, KeyFormat> configured;
  private final ConcurrentMap<String, KeyEncoding> encodings = new ConcurrentHashMap<>();

  /**
   * Creates a registry with the global default and no per-namespace override.
   *
   * @param defaultFormat the global default; {@code null} means {@link KeyFormat#TYPED}
   */
  public NamespaceKeys(@Nullable KeyFormat defaultFormat) {
    this(defaultFormat, Map.of());
  }

  /**
   * Creates a registry with the global default and per-namespace overrides.
   *
   * @param defaultFormat the global default; {@code null} means {@link KeyFormat#TYPED}
   * @param keyFormats    per-namespace formats, keyed by logical cache name
   * @throws IllegalArgumentException if a configured name contains a key delimiter
   */
  public NamespaceKeys(@Nullable KeyFormat defaultFormat, @Nullable Map<String, KeyFormat> keyFormats) {
    this.defaultFormat = defaultFormat == null ? KeyFormat.TYPED : defaultFormat;
    Map<String, KeyFormat> copy = new LinkedHashMap<>();
    if (keyFormats != null) {
      keyFormats.forEach((namespace, format) -> {
        validateName(namespace);
        copy.put(namespace, format == null ? this.defaultFormat : format);
      });
    }
    this.configured = Map.copyOf(copy);
  }

  /**
   * The namespace's encoder, resolving the configured format and caching the encoding.
   *
   * @param namespace the logical cache name
   * @return the encoder for this namespace
   */
  public KeyEncoding encodingOf(String namespace) {
    validateName(namespace);
    KeyEncoding cached = encodings.get(namespace);
    if (cached != null) {
      return cached;
    }
    KeyEncoding created = new KeyEncoding(namespace, formatOf(namespace));
    KeyEncoding existing = encodings.putIfAbsent(namespace, created);
    return existing != null ? existing : created;
  }

  /**
   * The physical prefix, including the format delimiter.
   *
   * @param namespace the logical cache name
   * @return {@code namespace + delimiter}
   */
  public String physicalPrefixOf(String namespace) {
    return encodingOf(namespace).physicalPrefix();
  }

  /**
   * The configured format of one namespace.
   *
   * @param namespace the logical cache name
   * @return the per-namespace override, or the global default
   */
  public KeyFormat formatOf(String namespace) {
    return configured.getOrDefault(namespace, defaultFormat);
  }

  /**
   * The explicitly configured namespaces, for diagnostics.
   *
   * @return every per-namespace override
   */
  public Map<String, KeyFormat> formats() {
    return configured;
  }

  /**
   * Validate one logical namespace name. Both delimiters are reserved so a PLAIN prefix and a
   * TYPED prefix can never match the same key.
   *
   * @param namespace the name to validate
   */
  public static void validateName(String namespace) {
    if (namespace == null || namespace.isBlank()) {
      throw new IllegalArgumentException("namespace must not be blank");
    }
    if (CacheKeysPolicy.containsDelimiter(namespace)) {
      throw new IllegalArgumentException("namespace '" + namespace + "' must not contain ':' or U+0000");
    }
  }
}
