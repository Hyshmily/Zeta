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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.annotation.support.CompiledExpression;
import io.github.hyshmily.zeta.annotation.support.ParameterBindings;
import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.policy.SubscriptionMode;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.SimpleEvaluationContext;

/** Pins {@link SubscriptionTracker} modes, escalation, ancestor prefix checks, and {@code OpPlus} literal extraction. */
@ZetaUnitTest
class SubscriptionTrackerTest {

  @Test
  void autoModeResolvesNarrowAndEscalatesOnceOnUncoveredKeyOrPrefix() {
    List<PrefixSubscription> updates = new ArrayList<>();
    SubscriptionTracker tracker = new SubscriptionTracker(SubscriptionMode.AUTO, List.of(), KeyRedactor.of(false));
    tracker.setListener(updates::add);

    tracker.resolve(Set.of(), Set.of("orders:v1:"), Set.of("users:"), false, false, false, null);
    updates.clear();

    assertThat(tracker.current().prefixes()).containsExactly("orders:v1:", "users:");
    assertThat(tracker.isEscalated()).isFalse();

    tracker.observeKey("orders:v1:42");
    assertThat(tracker.isEscalated()).isFalse();
    assertThat(updates).isEmpty();

    // Ancestor sweep "orders:" is NOT covered by descendant subscription "orders:v1:".
    tracker.observePrefix("orders:");
    assertThat(tracker.current()).isSameAs(PrefixSubscription.WILDCARD);
    assertThat(tracker.isEscalated()).isTrue();
    assertThat(updates).containsExactly(PrefixSubscription.WILDCARD);

    tracker.observeKey("billing:9");
    tracker.observeUnbounded();
    assertThat(updates).hasSize(1);
  }

  @Test
  void autoModeBatchObservationEscalatesOnFirstUncoveredKey() {
    List<PrefixSubscription> updates = new ArrayList<>();
    SubscriptionTracker tracker = new SubscriptionTracker(
      SubscriptionMode.AUTO,
      List.of("orders:"),
      KeyRedactor.of(true)
    );
    tracker.setListener(updates::add);
    tracker.resolve(Set.of(), Set.of(), Set.of(), false, false, false, null);
    updates.clear();

    tracker.observeKeys(new String[] { "orders:1", "orders:2" }, 2);
    assertThat(tracker.isEscalated()).isFalse();

    tracker.observeKeys(new String[] { "orders:1", "users:2" }, 2);
    assertThat(tracker.isEscalated()).isTrue();
    assertThat(updates).containsExactly(PrefixSubscription.WILDCARD);
  }

  @Test
  void autoModeStartsWildcardForCallbacksFallbackOrUnboundedAndAllowsExplicitNarrowing() {
    SubscriptionTracker callbackTracker = new SubscriptionTracker(
      SubscriptionMode.AUTO,
      List.of(),
      KeyRedactor.of(true)
    );
    callbackTracker.resolve(Set.of(), Set.of("orders:"), Set.of(), false, false, true, "HeatListener");
    assertThat(callbackTracker.current().isWildcard()).isTrue();

    SubscriptionTracker explicitWithCallback = new SubscriptionTracker(
      SubscriptionMode.AUTO,
      List.of("orders:"),
      KeyRedactor.of(true)
    );
    explicitWithCallback.resolve(Set.of(), Set.of(), Set.of(), false, false, true, "HeatListener");
    assertThat(explicitWithCallback.current().prefixes()).containsExactly("orders:");

    SubscriptionTracker fallbackTracker = new SubscriptionTracker(
      SubscriptionMode.AUTO,
      List.of(),
      KeyRedactor.of(true)
    );
    fallbackTracker.resolve(Set.of(), Set.of("orders:"), Set.of(), false, true, false, null);
    assertThat(fallbackTracker.current().isWildcard()).isTrue();

    SubscriptionTracker unboundedTracker = new SubscriptionTracker(
      SubscriptionMode.AUTO,
      List.of(),
      KeyRedactor.of(true)
    );
    unboundedTracker.resolve(Set.of(), Set.of("orders:"), Set.of(), true, false, false, null);
    assertThat(unboundedTracker.current().isWildcard()).isTrue();
  }

  @Test
  void strictModeAllowsEmptyAndNeverEscalates() {
    List<PrefixSubscription> updates = new ArrayList<>();
    SubscriptionTracker emptyStrict = new SubscriptionTracker(SubscriptionMode.STRICT, List.of(), KeyRedactor.of(true));
    emptyStrict.setListener(updates::add);
    emptyStrict.resolve(Set.of(), Set.of(), Set.of(), true, true, true, "SyncListener");
    updates.clear();

    assertThat(emptyStrict.current()).isSameAs(PrefixSubscription.NONE);
    emptyStrict.observeKey("orders:1");
    emptyStrict.observePrefix("orders:");
    emptyStrict.observeUnbounded();
    assertThat(emptyStrict.current()).isSameAs(PrefixSubscription.NONE);
    assertThat(emptyStrict.isEscalated()).isFalse();
    assertThat(updates).isEmpty();
  }

  @Test
  void allModeIgnoresPrefixesAndRejectsEmbeddedWildcard() {
    SubscriptionTracker all = new SubscriptionTracker(SubscriptionMode.ALL, List.of("orders:"), KeyRedactor.of(true));
    all.resolve(Set.of(), Set.of("users:"), Set.of(), false, false, false, null);
    assertThat(all.current()).isSameAs(PrefixSubscription.WILDCARD);

    assertThatThrownBy(() ->
      new SubscriptionTracker(SubscriptionMode.STRICT, List.of("orders:*"), KeyRedactor.of(true))
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("orders:");
  }

  @Test
  void compiledExpressionExtractsLeadingStringLiteralAcrossOpPlusSpine() throws Exception {
    Method sample = SampleService.class.getMethod("update", User.class, long.class);
    ParameterBindings bindings = ParameterBindings.of(SampleService.class, sample, new String[] { "user", "id" });
    SpelExpressionParser parser = new SpelExpressionParser();
    SimpleEvaluationContext empty = SimpleEvaluationContext.forReadOnlyDataBinding().build();

    assertThat(
      CompiledExpression.of(
        "'users:' + #result.id",
        parser,
        empty,
        "key",
        sample,
        bindings,
        true,
        false
      ).leadingStringLiteral()
    ).isEqualTo("users:");
    assertThat(
      CompiledExpression.of(
        "'users:' + #user.id + ':profile'",
        parser,
        empty,
        "key",
        sample,
        bindings,
        false,
        false
      ).leadingStringLiteral()
    ).isEqualTo("users:");
    assertThat(
      CompiledExpression.of(
        "'orders:' + #id",
        parser,
        empty,
        "prefix",
        sample,
        bindings,
        false,
        false
      ).leadingStringLiteral()
    ).isEqualTo("orders:");
    assertThat(
      CompiledExpression.of("#id", parser, empty, "key", sample, bindings, false, false).leadingStringLiteral()
    ).isNull();
    assertThat(
      CompiledExpression.of("'   ' + #id", parser, empty, "key", sample, bindings, false, false).leadingStringLiteral()
    ).isNull();
  }

  record User(long id) {}

  public static class SampleService {

    public User update(User user, long id) {
      return user;
    }
  }
}
