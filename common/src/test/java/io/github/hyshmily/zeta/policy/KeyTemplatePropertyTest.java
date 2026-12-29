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

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tag;

/** Property-based injectivity and canonical-rejection checks for {@link KeyTemplate}. */
@Tag("unit")
class KeyTemplatePropertyTest {

  private static final Method METHOD = sampleMethod();
  private static final KeyTemplate CATALOG = compile("catalog:{0}:{1}", Long.class, int.class);
  private static final KeyTemplate TENANT_PAGE = compile("t:{0}:{1}", String.class, int.class);
  private static final KeyTemplate UUID_PAIR = compile("pair:{0}-{1}", UUID.class, UUID.class);
  private static final KeyTemplate MIDDLE_STRING = compile("m:{0}:{1}:{2}", Mode.class, String.class, Long.class);
  private static final KeyTemplate MULTI_TYPED = compile("x:{0}/{1}/{2}", Mode.class, BigDecimal.class, Instant.class);
  private static final KeyTemplate CHAR_BOOL = compile("c:{0}:{1}:{2}", char.class, String.class, boolean.class);

  enum Mode {
    FAST,
    SAFE,
    OFF,
  }

  @SuppressWarnings("unused")
  public void sample() {}

  private static Method sampleMethod() {
    try {
      return KeyTemplatePropertyTest.class.getMethod("sample");
    } catch (NoSuchMethodException missing) {
      throw new AssertionError(missing);
    }
  }

  private static KeyTemplate compile(String raw, Class<?>... types) {
    KeyPattern.ParsedTemplate parsed = KeyPattern.parseTemplate(raw);
    return KeyTemplate.compile(parsed.pattern(), parsed.literals(), types);
  }

  @Property
  void catalogTemplateRoundTripsAllLongAndIntPairs(@ForAll long categoryId, @ForAll int page) {
    Object[] args = { categoryId, page };
    String key = CATALOG.format(args, METHOD, "cache key");

    assertThat(CATALOG.decode(key)).containsExactly(categoryId, page);
  }

  @Property
  void nonCanonicalCatalogNumbersAreRejected(@ForAll("nonNegativeInts") int value) {
    assertThat(CATALOG.decode("catalog:0" + value + ":" + value)).isNull();
    assertThat(CATALOG.decode("catalog:+" + value + ":" + value)).isNull();
    assertThat(CATALOG.decode("catalog:" + value + ": " + value)).isNull();
  }

  @Property
  void unboundedStringMeetingSlotPreservesEmbeddedDelimiters(
    @ForAll("nonBlankWithColons") String tenant,
    @ForAll int page
  ) {
    Object[] args = { tenant, page };
    String key = TENANT_PAGE.format(args, METHOD, "cache key");

    assertThat(TENANT_PAGE.decode(key)).containsExactly(tenant, page);
  }

  @Property
  void middleStringMeetingSlotRoundTripsWithSurroundingScalars(
    @ForAll Mode mode,
    @ForAll("nonBlankWithColons") String label,
    @ForAll long id
  ) {
    Object[] args = { mode, label, id };
    String key = MIDDLE_STRING.format(args, METHOD, "cache key");

    assertThat(MIDDLE_STRING.decode(key)).containsExactly(mode, label, id);
  }

  @Property
  void adjacentUuidPairRoundTripsOverHyphenDelimiter(@ForAll("uuids") UUID first, @ForAll("uuids") UUID second) {
    Object[] args = { first, second };
    String key = UUID_PAIR.format(args, METHOD, "cache key");

    assertThat(UUID_PAIR.decode(key)).containsExactly(first, second);
    String upperFirst = first.toString().toUpperCase();
    if (!upperFirst.equals(first.toString())) {
      assertThat(UUID_PAIR.decode("pair:" + upperFirst + "-" + second)).isNull();
    }
  }

  @Property
  void typedMultiSlotTemplateRoundTripsEnumDecimalAndInstant(
    @ForAll Mode mode,
    @ForAll("decimals") BigDecimal amount,
    @ForAll("instants") Instant timestamp
  ) {
    Object[] args = { mode, amount, timestamp };
    String key = MULTI_TYPED.format(args, METHOD, "cache key");

    assertThat(MULTI_TYPED.decode(key)).containsExactly(mode, amount, timestamp);
  }

  @Property
  void charStringAndBooleanTemplateRoundTripsIncludingDelimiterChars(
    @ForAll("asciiChars") char flag,
    @ForAll("nonBlankWithColons") String text,
    @ForAll boolean enabled
  ) {
    Object[] args = { flag, text, enabled };
    String key = CHAR_BOOL.format(args, METHOD, "cache key");

    assertThat(CHAR_BOOL.decode(key)).containsExactly(flag, text, enabled);
  }

  @Provide
  Arbitrary<Integer> nonNegativeInts() {
    return Arbitraries.integers().between(0, 10_000);
  }

  @Provide
  Arbitrary<String> nonBlankWithColons() {
    return Arbitraries.strings()
      .withChars('a', 'b', '0', '1', ':', '-', '_', '/')
      .ofMinLength(1)
      .ofMaxLength(20)
      .filter(s -> !s.isBlank());
  }

  @Provide
  Arbitrary<Character> asciiChars() {
    return Arbitraries.chars().range(' ', '~');
  }

  @Provide
  Arbitrary<UUID> uuids() {
    return Combinators.combine(Arbitraries.longs(), Arbitraries.longs()).as(UUID::new);
  }

  @Provide
  Arbitrary<BigDecimal> decimals() {
    return Combinators.combine(
      Arbitraries.longs().between(-1_000_000L, 1_000_000L),
      Arbitraries.integers().between(-3, 4)
    ).as(BigDecimal::valueOf);
  }

  @Provide
  Arbitrary<Instant> instants() {
    return Arbitraries.longs().between(0L, 2_000_000_000_000L).map(Instant::ofEpochMilli);
  }
}
