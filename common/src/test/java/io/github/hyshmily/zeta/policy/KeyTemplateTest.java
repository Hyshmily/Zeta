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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Pins {@link KeyPattern} and {@link KeyTemplate} parsing, injectivity, and canonical codecs. */
@ZetaUnitTest
class KeyTemplateTest {

  private static final Method SAMPLE_METHOD = sampleMethod();

  enum Region {
    US,
    EU,
    APAC,
  }

  enum NonAsciiMode {
    普通,
    VIP,
  }

  enum CustomTextEnum {
    ALPHA {
      @Override
      public String toString() {
        return "alpha-custom";
      }
    },
  }

  enum DelimitedEnum {
    FOO_BAR,
  }

  enum EmptyEnum {}

  @SuppressWarnings("unused")
  public void sample() {}

  private static Method sampleMethod() {
    try {
      return KeyTemplateTest.class.getMethod("sample");
    } catch (NoSuchMethodException missing) {
      throw new AssertionError(missing);
    }
  }

  private static KeyTemplate compile(String raw, Class<?>... types) {
    KeyPattern.ParsedTemplate parsed = KeyPattern.parseTemplate(raw);
    return KeyTemplate.compile(parsed.pattern(), parsed.literals(), types);
  }

  @Test
  void templateCanonicalIdentityAndSingleSlotCollapse() {
    KeyPattern named = KeyPattern.parse("catalog:{categoryId}:{page}");
    KeyPattern positional = KeyPattern.parse("catalog:{0}:{1}");
    KeyPattern anonymous = KeyPattern.parse("catalog:{}:{}");

    assertThat(named.kind()).isEqualTo(KeyPattern.Kind.TEMPLATE);
    assertThat(named.raw()).isEqualTo("catalog:{0}:{1}");
    assertThat(named.shardKey()).isEqualTo("catalog:{0}:{1}");
    assertThat(named.slotCount()).isEqualTo(2);
    assertThat(named).isEqualTo(positional).isEqualTo(anonymous);
    assertThat(named.hashCode()).isEqualTo(positional.hashCode()).isEqualTo(anonymous.hashCode());

    KeyPattern collapsed = KeyPattern.parse("users:{id}");
    KeyPattern wildcard = KeyPattern.parse("users:*");
    assertThat(collapsed.kind()).isEqualTo(KeyPattern.Kind.PREFIX);
    assertThat(collapsed).isEqualTo(wildcard);
    assertThat(collapsed.raw()).isEqualTo("users:*");
    assertThat(collapsed.shardKey()).isEqualTo("users:");
    assertThat(KeyPattern.parseTemplate("users:{id}").explicitWildcard()).isFalse();
    assertThat(KeyPattern.parseTemplate("users:*").explicitWildcard()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(
    strings = {
      "",
      "   ",
      "*",
      "users:*:profile",
      "users:{id}*",
      "{id}",
      "{0}:{1}",
      "   {0}:{1}",
      "catalog:{0}{1}",
      "catalog:{unclosed",
      "catalog:unopened}",
      "catalog:{{id}}",
      "catalog:{01}:{2}",
      "catalog:{bad-name}:{1}",
      "catalog:{1a}:{0}",
    }
  )
  void rejectsInvalidPatternSyntax(String raw) {
    assertThatThrownBy(() -> KeyPattern.parseTemplate(raw)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void matchesTemplatePreventsInternalSeparatorFromOverlappingTail() {
    KeyPattern pattern = KeyPattern.parse("catalog:{0}:{1}:end");

    assertThat(pattern.matches("catalog:a:b:end")).isTrue();
    assertThat(pattern.matches("catalog:ab:c:end")).isTrue();
    assertThat(pattern.matches("catalog:a:b:c:end")).isTrue();
    assertThat(pattern.matches("catalog:a:end")).isFalse();
    assertThat(pattern.matches("catalog:a::end")).isFalse();
    assertThat(pattern.matches("catalog::b:end")).isFalse();
    assertThat(pattern.matches("catalog:a:b:other")).isFalse();
    assertThat(pattern.matches("orders:a:b:end")).isFalse();
  }

  @Test
  void decodesCompositeCatalogAndStringMeetingSlotsInEveryPosition() {
    KeyTemplate catalog = compile("catalog:{categoryId}:{page}", Long.class, int.class);
    String catalogKey = catalog.format(new Object[] { 42L, 3 }, SAMPLE_METHOD, "cache key");
    assertThat(catalogKey).isEqualTo("catalog:42:3");
    assertThat(catalog.decode(catalogKey)).containsExactly(42L, 3);
    assertThat(catalog.decode("catalog:-7:0")).containsExactly(-7L, 0);

    // String meeting slot in first position, containing delimiter and starting with separator.
    KeyTemplate firstString = compile("catalog:{tenant}:{page}", String.class, int.class);
    assertThat(firstString.decode("catalog:a:b:c:2")).containsExactly("a:b:c", 2);
    assertThat(firstString.decode("catalog::foo:1")).containsExactly(":foo", 1);
    assertThat(firstString.decode("catalog: :1")).isNull();

    // String meeting slot in middle position bounded on both sides by anchor-separated scalars.
    KeyTemplate middleString = compile("t:{region}:{label}:{id}", Region.class, String.class, Long.class);
    String midKey = middleString.format(new Object[] { Region.EU, "x:y:z", 99L }, SAMPLE_METHOD, "cache key");
    assertThat(midKey).isEqualTo("t:EU:x:y:z:99");
    assertThat(middleString.decode(midKey)).containsExactly(Region.EU, "x:y:z", 99L);

    // String meeting slot in last position.
    KeyTemplate lastString = compile("docs:{id}:{path}", Long.class, String.class);
    assertThat(lastString.decode("docs:5:a:b:c")).containsExactly(5L, "a:b:c");
  }

  @Test
  void handlesFixedWidthUuidAndCharMultiCharAnchorsAndNonAsciiEnums() {
    // Adjacent UUIDs separated by '-' rely on fixedLength = 36 rather than alphabet exclusion.
    KeyTemplate uuidPair = compile("pair:{first}-{second}", UUID.class, UUID.class);
    UUID u1 = UUID.fromString("12345678-1234-5678-1234-56781234567a");
    UUID u2 = UUID.fromString("abcdefab-cdef-1234-5678-abcdefabcdef");
    String pairKey = uuidPair.format(new Object[] { u1, u2 }, SAMPLE_METHOD, "cache key");
    assertThat(uuidPair.decode(pairKey)).containsExactly(u1, u2);
    assertThat(uuidPair.decode("pair:" + u1.toString().toUpperCase() + "-" + u2)).isNull();
    assertThat(uuidPair.decode("pair:short-" + u2)).isNull();
    assertThat(uuidPair.decode("pair:" + u1 + "-short")).isNull();

    // Single-char fixed width allows ':' as both value and delimiter and allows single space ' '.
    KeyTemplate charTemplate = compile("p:{0}:{1}", char.class, String.class);
    assertThat(charTemplate.format(new Object[] { ':', "val" }, SAMPLE_METHOD, "cache key")).isEqualTo("p:::val");
    assertThat(charTemplate.decode("p:::val")).containsExactly(':', "val");
    assertThat(charTemplate.format(new Object[] { ' ', "val" }, SAMPLE_METHOD, "cache key")).isEqualTo("p: :val");
    assertThat(charTemplate.decode("p: :val")).containsExactly(' ', "val");

    // Multi-char separator whose anchor char sits inside the separator rather than at its edge.
    KeyTemplate multiSep = compile("items:{tenant}-v{page}", String.class, int.class);
    assertThat(multiSep.decode("items:acme-v2-v3")).containsExactly("acme-v2", 3);
    assertThat(multiSep.decode("items:acme-x3")).isNull();

    KeyTemplate intWithDigitSep = compile("n:{0}0:{1}", Integer.class, Integer.class);
    assertThat(intWithDigitSep.decode("n:100:2")).containsExactly(10, 2);
    assertThat(intWithDigitSep.decode("n:10:2")).containsExactly(1, 2);
    assertThat(intWithDigitSep.decode("n:0:2")).isNull();

    // Non-ASCII enum constants populate the extra-char fallback table and still reject name() != toString().
    KeyTemplate nonAscii = compile("tier:{mode}:{id}", NonAsciiMode.class, int.class);
    assertThat(nonAscii.decode("tier:普通:4")).containsExactly(NonAsciiMode.普通, 4);
    assertThat(nonAscii.decode("tier:VIP:4")).containsExactly(NonAsciiMode.VIP, 4);

    // Char as meeting slot accepts exactly one character and rejects multi-character slices.
    KeyTemplate charCenter = compile("p:{0}:{1}", int.class, char.class);
    assertThat(charCenter.decode("p:1:a")).containsExactly(1, 'a');
    assertThat(charCenter.decode("p:1:ab")).isNull();

    // Multi-slot templates over non-colliding delimiters for LocalTime, LocalDateTime, and Duration.
    KeyTemplate temporal = compile("t:{0}|{1}|{2}", LocalTime.class, LocalDateTime.class, Duration.class);
    String tempKey = temporal.format(
      new Object[] { LocalTime.of(12, 30), LocalDateTime.of(2026, 6, 15, 12, 30), Duration.ofMinutes(5) },
      SAMPLE_METHOD,
      "cache key"
    );
    assertThat(temporal.decode(tempKey)).containsExactly(
      LocalTime.of(12, 30),
      LocalDateTime.of(2026, 6, 15, 12, 30),
      Duration.ofMinutes(5)
    );
  }

  @Test
  void coversAllSeventeenJdkScalarsAndRejectsNonCanonicalSpellings() {
    assertThat(compile("k:{0}", boolean.class).decode("k:true")).containsExactly(true);
    assertThat(compile("k:{0}", boolean.class).decode("k:TRUE")).isNull();
    assertThat(compile("k:{0}", byte.class).decode("k:-128")).containsExactly((byte) -128);
    assertThat(compile("k:{0}", short.class).decode("k:32767")).containsExactly((short) 32767);
    assertThat(compile("k:{0}", int.class).decode("k:01")).isNull();
    assertThat(compile("k:{0}", int.class).decode("k:+1")).isNull();
    assertThat(compile("k:{0}", int.class).decode("k:-0")).isNull();
    assertThat(compile("k:{0}", int.class).decode("k:\u0661")).isNull();
    assertThat(compile("k:{0}", long.class).decode("k:9000000000")).containsExactly(9_000_000_000L);
    assertThat(compile("k:{0}", float.class).decode("k:NaN")).containsExactly(Float.NaN);
    assertThat(compile("k:{0}", double.class).decode("k:-Infinity")).containsExactly(Double.NEGATIVE_INFINITY);
    assertThat(compile("k:{0}", double.class).decode("k:1.0d")).isNull();
    assertThat(compile("k:{0}", double.class).decode("k: 1.0 ")).isNull();
    assertThat(compile("k:{0}", BigInteger.class).decode("k:-12345678901234567890")).containsExactly(
      new BigInteger("-12345678901234567890")
    );
    assertThat(compile("k:{0}", BigDecimal.class).decode("k:1E+5")).containsExactly(new BigDecimal("1E+5"));
    assertThat(compile("k:{0}", LocalDate.class).decode("k:2026-06-15")).containsExactly(LocalDate.of(2026, 6, 15));
    assertThat(compile("k:{0}", LocalTime.class).decode("k:12:30")).containsExactly(LocalTime.of(12, 30));
    assertThat(compile("k:{0}", LocalTime.class).decode("k:12:00:00")).isNull();
    assertThat(compile("k:{0}", LocalDateTime.class).decode("k:2026-06-15T12:30")).containsExactly(
      LocalDateTime.of(2026, 6, 15, 12, 30)
    );
    assertThat(compile("k:{0}", Instant.class).decode("k:2026-06-15T12:00:00Z")).containsExactly(
      Instant.parse("2026-06-15T12:00:00Z")
    );
    assertThat(compile("k:{0}", Duration.class).decode("k:PT5M")).containsExactly(Duration.ofMinutes(5));
    assertThat(compile("k:{0}", Duration.class).decode("k:PT60S")).isNull();
  }

  static Stream<Arguments> ambiguousTemplates() {
    return Stream.of(
      Arguments.of("p:{0}:{1}", new Class<?>[] { String.class, String.class }),
      Arguments.of("p:{0}-{1}", new Class<?>[] { Integer.class, Integer.class }),
      Arguments.of("p:{0}:{1}", new Class<?>[] { LocalTime.class, LocalTime.class }),
      Arguments.of("p:{0}:{1}", new Class<?>[] { Instant.class, Instant.class }),
      Arguments.of("p:{0}-{1}", new Class<?>[] { LocalDate.class, LocalDate.class }),
      Arguments.of("p:{0}.{1}", new Class<?>[] { BigDecimal.class, BigDecimal.class }),
      Arguments.of("p:{0}_{1}", new Class<?>[] { DelimitedEnum.class, DelimitedEnum.class })
    );
  }

  @ParameterizedTest
  @MethodSource("ambiguousTemplates")
  void rejectsAmbiguousDelimitersAtCompileTime(String raw, Class<?>[] types) {
    assertThatThrownBy(() -> compile(raw, types))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("ambiguous");
  }

  @Test
  void rejectsUnsupportedTypesAndEnforcesForwardContract() {
    assertThat(KeyTemplate.ScalarCodec.of(EmptyEnum.class)).isNull();
    assertThat(KeyTemplate.ScalarCodec.of(CustomTextEnum.class)).isNull();
    assertThat(KeyTemplate.ScalarCodec.of(Object.class)).isNull();

    KeyPattern.ParsedTemplate parsed = KeyPattern.parseTemplate("orders:{0}:{1}");
    KeyTemplate forwardOnly = KeyTemplate.compileForward(
      parsed.pattern(),
      parsed.literals(),
      new Class<?>[] { Object.class, String.class },
      new int[] { 0, 1 }
    );
    assertThat(forwardOnly.isReversible()).isFalse();
    assertThat(forwardOnly.format(new Object[] { "acme", "o1" }, SAMPLE_METHOD, "cache key")).isEqualTo(
      "orders:acme:o1"
    );
    assertThatThrownBy(() -> forwardOnly.format(new Object[] { null, "o1" }, SAMPLE_METHOD, "cache key"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("null");
    assertThatThrownBy(() -> forwardOnly.format(new Object[] { List.of("a"), "o1" }, SAMPLE_METHOD, "cache key"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("container");
    assertThatThrownBy(() -> forwardOnly.format(new Object[] { "acme", "   " }, SAMPLE_METHOD, "cache key"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("blank");
    assertThatThrownBy(() -> forwardOnly.decode("orders:acme:o1")).isInstanceOf(NullPointerException.class);
  }
}
