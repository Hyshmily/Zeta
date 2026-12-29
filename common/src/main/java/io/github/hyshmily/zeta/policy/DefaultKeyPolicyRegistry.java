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
package io.github.hyshmily.zeta.policy;

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Default {@link KeyPolicyRegistry} backed by a {@link KeyPolicyStore}.
 */
@Internal
public final class DefaultKeyPolicyRegistry implements KeyPolicyRegistry {

  private final KeyPolicyStore store;

  private DefaultKeyPolicyRegistry(KeyPolicyStore store) {
    this.store = store;
  }

  /** Creates a registry bound to {@code store}. */
  public static DefaultKeyPolicyRegistry create(KeyPolicyStore store) {
    return new DefaultKeyPolicyRegistry(store);
  }

  @Override
  public void pattern(String pattern, Consumer<KeyRegistration> spec) {
    Objects.requireNonNull(spec, "spec");
    Registration registration = new Registration(KeyPattern.parseTemplate(pattern));
    try {
      spec.accept(registration);
    } finally {
      registration.seal();
    }
    registration.publish();
  }

  @Override
  @SuppressWarnings("unchecked")
  public void fallbackLoader(CacheLoader<?> loader) {
    store.setFallbackLoader((CacheLoader<Object>) Objects.requireNonNull(loader, "loader"));
  }

  @Override
  @SuppressWarnings("unchecked")
  public void fallbackBatchLoader(BatchCacheLoader<?> loader) {
    store.setFallbackBatchLoader((BatchCacheLoader<Object>) Objects.requireNonNull(loader, "loader"));
  }

  @Override
  public void subscribe(String... prefixes) {
    store.addExplicitSubscriptions(prefixes);
  }

  private final class Registration implements KeyRegistration {

    private final KeyPattern pattern;
    private final KeyPattern.ParsedTemplate parsed;
    private long softTtlMs;
    private long hardTtlMs;
    private boolean sealed;
    private @Nullable HeatTrigger prewarm;
    private @Nullable HeatTrigger keepWarm;
    private @Nullable CacheLoader<Object> loader;
    private @Nullable BatchCacheLoader<Object> batchLoader;

    private Registration(KeyPattern.ParsedTemplate parsed) {
      this.parsed = parsed;
      this.pattern = parsed.pattern();
    }

    @Override
    public KeyRegistration prewarm(HeatTrigger trigger) {
      assertOpen();
      if (this.prewarm != null) {
        throw new IllegalStateException("pattern '" + displayPattern() + "' prewarm trigger is already set");
      }
      this.prewarm = Objects.requireNonNull(trigger, "trigger");
      return this;
    }

    @Override
    public KeyRegistration keepWarm(HeatTrigger trigger) {
      assertOpen();
      if (this.keepWarm != null) {
        throw new IllegalStateException("pattern '" + displayPattern() + "' keepWarm trigger is already set");
      }
      this.keepWarm = Objects.requireNonNull(trigger, "trigger");
      return this;
    }

    @Override
    public KeyRegistration ttl(Ttl ttl) {
      assertOpen();
      Objects.requireNonNull(ttl, "ttl");
      declareHardAndSoft(ttl.hardTtlMs(), ttl.hasSoftTtl() ? ttl.softTtlMs() : -1L);
      return this;
    }

    @Override
    public KeyRegistration hardTtl(Duration hardTtl) {
      assertOpen();
      declareHard(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"));
      return this;
    }

    @Override
    public KeyRegistration hardTtlPermanent() {
      assertOpen();
      declareHard(Long.MAX_VALUE);
      return this;
    }

    @Override
    public KeyRegistration softTtl(Duration softTtl) {
      assertOpen();
      declareSoft(TtlPolicy.requireDurationMs(softTtl, "softTtl"));
      return this;
    }

    @Override
    public KeyRegistration disableSoftTtl() {
      assertOpen();
      declareSoft(-1L);
      return this;
    }

    private void declareHardAndSoft(long hardMs, long softMs) {
      requireHardUndeclared();
      requireSoftUndeclared();
      this.hardTtlMs = hardMs;
      this.softTtlMs = softMs;
    }

    private void declareHard(long hardMs) {
      requireHardUndeclared();
      this.hardTtlMs = hardMs;
    }

    private void declareSoft(long softMs) {
      requireSoftUndeclared();
      this.softTtlMs = softMs;
    }

    private void requireHardUndeclared() {
      if (this.hardTtlMs != 0L) {
        throw new IllegalStateException(
          "pattern '" + displayPattern() + "' hard TTL is already declared; keep one declaration"
        );
      }
    }

    private void requireSoftUndeclared() {
      if (this.softTtlMs != 0L) {
        throw new IllegalStateException(
          "pattern '" + displayPattern() + "' soft TTL is already declared; keep one declaration"
        );
      }
    }

    @Override
    @SuppressWarnings("unchecked")
    public KeyRegistration loader(CacheLoader<?> loader) {
      assertOpen();
      requireLoaderUnset();
      this.loader = (CacheLoader<Object>) Objects.requireNonNull(loader, "loader");
      return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public KeyRegistration suffixLoader(CacheLoader<?> loader) {
      assertOpen();
      requirePrefixForSuffix("suffixLoader", "loader");
      requireLoaderUnset();
      CacheLoader<Object> delegate = (CacheLoader<Object>) Objects.requireNonNull(loader, "loader");
      int prefixLength = pattern.literal().length();
      this.loader = new CacheLoader<>() {
        @Override
        public @Nullable Object load(String key) {
          return delegate.load(key.substring(prefixLength));
        }

        @Override
        public @Nullable Object reload(String key) {
          return delegate.reload(key.substring(prefixLength));
        }

        @Override
        public boolean isCacheable(String key, Object value) {
          return delegate.isCacheable(key.substring(prefixLength), value);
        }
      };
      return this;
    }

    @Override
    public <ID> KeyRegistration suffixLoader(
      Function<String, ? extends @Nullable ID> parser,
      Function<ID, ? extends @Nullable Object> loader
    ) {
      assertOpen();
      requirePrefixForSuffix("suffixLoader", "loader");
      requireLoaderUnset();
      Objects.requireNonNull(parser, "parser");
      Objects.requireNonNull(loader, "loader");
      int prefixLength = pattern.literal().length();
      this.loader = key -> {
        ID id = parseSuffix(parser, key.substring(prefixLength));
        return id == null ? null : loader.apply(id);
      };
      return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public KeyRegistration batchLoader(BatchCacheLoader<?> loader) {
      assertOpen();
      requireBatchLoaderUnset();
      this.batchLoader = (BatchCacheLoader<Object>) Objects.requireNonNull(loader, "loader");
      return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public KeyRegistration suffixBatchLoader(BatchCacheLoader<?> loader) {
      assertOpen();
      requirePrefixForSuffix("suffixBatchLoader", "batchLoader");
      requireBatchLoaderUnset();
      BatchCacheLoader<Object> delegate = (BatchCacheLoader<Object>) Objects.requireNonNull(loader, "loader");
      String prefix = pattern.literal();
      int prefixLength = prefix.length();
      this.batchLoader = new BatchCacheLoader<>() {
        @Override
        public @Nullable Map<String, Object> loadBatch(Set<String> keys) {
          return rekey(delegate.loadBatch(stripAll(keys, prefixLength)), prefix);
        }

        @Override
        public @Nullable Map<String, Object> reloadBatch(Set<String> keys) {
          return rekey(delegate.reloadBatch(stripAll(keys, prefixLength)), prefix);
        }

        @Override
        public boolean isCacheable(String key, Object value) {
          return delegate.isCacheable(key.substring(prefixLength), value);
        }
      };
      return this;
    }

    @Override
    public <ID> KeyRegistration suffixBatchLoader(
      Function<String, ? extends @Nullable ID> parser,
      Function<Set<ID>, ? extends @Nullable Map<ID, ?>> loader
    ) {
      assertOpen();
      requirePrefixForSuffix("suffixBatchLoader", "batchLoader");
      requireBatchLoaderUnset();
      Objects.requireNonNull(parser, "parser");
      Objects.requireNonNull(loader, "loader");
      int prefixLength = pattern.literal().length();
      this.batchLoader = keys -> {
        Map<String, ID> keyToId = new LinkedHashMap<>(CollectionSizing.capacity(keys.size()));
        Set<ID> ids = new LinkedHashSet<>(CollectionSizing.capacity(keys.size()));
        for (String key : keys) {
          ID id = parseSuffix(parser, key.substring(prefixLength));
          if (id != null) {
            keyToId.put(key, id);
            ids.add(id);
          }
        }
        if (keyToId.isEmpty()) {
          return Map.of();
        }
        Map<ID, ?> loaded = loader.apply(Collections.unmodifiableSet(ids));
        if (loaded == null || loaded.isEmpty()) {
          return Map.of();
        }
        Map<String, Object> mapped = new LinkedHashMap<>(CollectionSizing.capacity(keyToId.size()));
        keyToId.forEach((fullKey, id) -> {
          Object value = loaded.get(id);
          if (value != null) {
            mapped.put(fullKey, value);
          }
        });
        return mapped;
      };
      return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <A> KeyRegistration templateLoader(Class<A> type, Function<A, ? extends @Nullable Object> loader) {
      assertOpen();
      requireLoaderUnset();
      Objects.requireNonNull(type, "type");
      Objects.requireNonNull(loader, "loader");
      KeyTemplate template = compileTemplate(new Class<?>[] { type });
      this.loader = key -> {
        Object[] args = template.decode(key);
        return args == null ? null : loader.apply((A) args[0]);
      };
      return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <A, B> KeyRegistration templateLoader(
      Class<A> firstType,
      Class<B> secondType,
      BiFunction<A, B, ? extends @Nullable Object> loader
    ) {
      assertOpen();
      requireLoaderUnset();
      Objects.requireNonNull(firstType, "firstType");
      Objects.requireNonNull(secondType, "secondType");
      Objects.requireNonNull(loader, "loader");
      KeyTemplate template = compileTemplate(new Class<?>[] { firstType, secondType });
      this.loader = key -> {
        Object[] args = template.decode(key);
        return args == null ? null : loader.apply((A) args[0], (B) args[1]);
      };
      return this;
    }

    @Override
    public KeyRegistration templateLoader(
      List<Class<?>> slotTypes,
      Function<Object[], ? extends @Nullable Object> loader
    ) {
      assertOpen();
      requireLoaderUnset();
      List<Class<?>> types = List.copyOf(Objects.requireNonNull(slotTypes, "slotTypes"));
      Objects.requireNonNull(loader, "loader");
      KeyTemplate template = compileTemplate(types.toArray(Class<?>[]::new));
      this.loader = key -> {
        Object[] args = template.decode(key);
        return args == null ? null : loader.apply(args);
      };
      return this;
    }

    @Override
    public KeyRegistration decodedLoader(
      KeyDecoder decoder,
      Function<@Nullable Object[], ? extends @Nullable Object> loader
    ) {
      assertOpen();
      requireLoaderUnset();
      Objects.requireNonNull(decoder, "decoder");
      Objects.requireNonNull(loader, "loader");
      if (pattern.isExact()) {
        throw new IllegalStateException(
          "pattern '" + displayPattern() + "' is an exact key; use loader(...) instead of decodedLoader(...)"
        );
      }
      this.loader = key -> {
        @Nullable
        Object[] args = decoder.decode(key);
        return args == null ? null : loader.apply(args);
      };
      return this;
    }

    private KeyTemplate compileTemplate(Class<?>[] slotTypes) {
      if (pattern.isExact()) {
        throw new IllegalStateException(
          "pattern '" + displayPattern() + "' is an exact key; use loader(...) instead of templateLoader(...)"
        );
      }
      if (pattern.isPrefix()) {
        if (slotTypes.length != 1) {
          throw new IllegalStateException(
            "pattern '" + displayPattern() + "' expects 1 slot type, got " + slotTypes.length
          );
        }
        String[] literals = parsed.literals().length == 2 ? parsed.literals() : new String[] { pattern.literal(), "" };
        return KeyTemplate.compile(pattern, literals, slotTypes);
      }
      if (slotTypes.length != pattern.slotCount()) {
        throw new IllegalStateException(
          "pattern '" +
            displayPattern() +
            "' declares " +
            pattern.slotCount() +
            " slots, but templateLoader received " +
            slotTypes.length +
            " types"
        );
      }
      return KeyTemplate.compile(pattern, parsed.literals(), slotTypes);
    }

    private void requireLoaderUnset() {
      if (this.loader != null) {
        throw new IllegalStateException("pattern '" + displayPattern() + "' loader is already set");
      }
    }

    private void requireBatchLoaderUnset() {
      if (this.batchLoader != null) {
        throw new IllegalStateException("pattern '" + displayPattern() + "' batchLoader is already set");
      }
    }

    private void requirePrefixForSuffix(String method, String alternative) {
      if (!pattern.isPrefix()) {
        String hint = pattern.isTemplate() ? "templateLoader" : alternative;
        throw new IllegalStateException(
          "pattern '" +
            displayPattern() +
            "' is " +
            (pattern.isTemplate() ? "a template pattern" : "an exact key") +
            ", not a prefix pattern; use " +
            hint +
            "(...) instead of " +
            method +
            "(...)"
        );
      }
    }

    private static <ID> @Nullable ID parseSuffix(Function<String, ? extends @Nullable ID> parser, String suffix) {
      try {
        return parser.apply(suffix);
      } catch (RuntimeException malformed) {
        return null;
      }
    }

    private static Set<String> stripAll(Set<String> keys, int prefixLength) {
      Set<String> stripped = new LinkedHashSet<>(CollectionSizing.capacity(keys.size()));
      for (String key : keys) {
        stripped.add(key.substring(prefixLength));
      }
      return Collections.unmodifiableSet(stripped);
    }

    private static @Nullable Map<String, Object> rekey(@Nullable Map<String, Object> raw, String prefix) {
      if (raw == null || raw.isEmpty()) {
        return null;
      }
      Map<String, Object> out = new LinkedHashMap<>(CollectionSizing.capacity(raw.size()));
      raw.forEach((suffix, value) -> {
        if (suffix != null && value != null) {
          out.put(prefix + suffix, value);
        }
      });
      return out;
    }

    private void seal() {
      sealed = true;
    }

    private void assertOpen() {
      if (sealed) {
        throw new IllegalStateException(
          "pattern '" + displayPattern() + "' registration scope is closed; configure it inside pattern(pattern, spec)"
        );
      }
    }

    private String displayPattern() {
      return CacheKeysPolicy.formatForLog(pattern.raw());
    }

    private void publish() {
      if (
        loader == null &&
        batchLoader == null &&
        prewarm == null &&
        keepWarm == null &&
        hardTtlMs == 0L &&
        softTtlMs == 0L
      ) {
        throw new IllegalStateException("pattern '" + displayPattern() + "' declares no loader, no trigger and no TTL");
      }
      TtlDeclaration ttl = TtlDeclaration.ofDeclared(hardTtlMs, softTtlMs);
      store.registerProgrammaticPattern(pattern, prewarm, keepWarm, loader, batchLoader, ttl);
    }
  }
}
