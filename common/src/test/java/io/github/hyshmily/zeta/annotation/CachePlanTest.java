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
package io.github.hyshmily.zeta.annotation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.annotation.CachePlan.Invalidate.Operation;
import io.github.hyshmily.zeta.annotation.CachePlan.Invalidate.Phase;
import io.github.hyshmily.zeta.annotation.support.CompiledExpression;
import io.github.hyshmily.zeta.annotation.support.ParameterBindings;
import io.github.hyshmily.zeta.annotation.support.ZetaEvaluationContext;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.StalePolicy;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.expression.spel.standard.SpelExpressionParser;

@ZetaUnitTest
@DisplayName("CachePlan")
class CachePlanTest {

  private static final ZetaEvaluationContext.ExpressionSupport SUPPORT =
    ZetaEvaluationContext.ExpressionSupport.defaults();

  private static final SpelExpressionParser PARSER = new SpelExpressionParser();

  @Test
  @DisplayName("a constructor reference is standard SpEL and evaluates at runtime")
  void constructorReferenceEvaluates() {
    Method method = method("noArgs");

    assertThat(ttl("hardTtl", "new java.math.BigInteger('60000')", method, false).evaluate(null)).isEqualTo(60_000L);
  }

  @Test
  @DisplayName("a constructor reference in a soft TTL follows the disable sentinel")
  void constructorReferenceFollowsTheDisableSentinel() {
    Method method = method("noArgs");

    assertThat(ttl("softTtl", "new java.math.BigDecimal('-1')", method, true).evaluate(null)).isEqualTo(-1L);
  }

  @Test
  @DisplayName("a type reference is standard SpEL and folds when context-free")
  void typeReferenceFolds() {
    Method method = method("noArgs");

    assertThat(ttl("hardTtl", "T(java.lang.Math).abs(-60000)", method, false).evaluate(null)).isEqualTo(60_000L);
  }

  @Test
  @DisplayName("a type reference in a key resolves to its value at call time")
  void typeReferenceKeyResolves() {
    Method method = method("noArgs");
    CachePlan.Key key = CachePlan.Key.of(
      method,
      compiled("T(java.lang.Math).max(1, 2)", method),
      bindings(method),
      "cache key",
      null
    );

    assertThat(key.needsContext()).isFalse();
    assertThat(key.resolve(new Object[0], null)).isEqualTo("2");
  }

  @Test
  @DisplayName("a constant key folds at resolution and every call returns the same text")
  void constantKeyFoldsWithoutAContext() {
    Method method = method("noArgs");
    CachePlan.Key key = CachePlan.Key.of(
      method,
      compiled("'users:' + (1 + 1)", method),
      bindings(method),
      "cache key",
      null
    );

    assertThat(key.needsContext()).isFalse();
    assertThat(key.resultDependent()).isFalse();
    assertThat(key.resolve(new Object[0], null)).isEqualTo("users:2");
    assertThat(key.resolve(new Object[0], null)).isEqualTo("users:2");
  }

  @Test
  @DisplayName("a constant arithmetic TTL folds to a millisecond constant at resolution")
  void constantArithmeticFolds() {
    CachePlan.Ttl ttl = ttl("softTtl", "60 * 1000", method("noArgs"), true);

    assertThat(ttl.isConstant()).isTrue();
    assertThat(ttl.evaluate(null)).isEqualTo(60_000L);
    assertThat(ttl.needsContext()).isFalse();
  }

  @Test
  @DisplayName("a folded constant that overflows 32-bit SpEL arithmetic fails startup")
  void overflowingConstantArithmeticFailsStartup() {
    Method method = method("noArgs");

    assertThatThrownBy(() -> ttl("softTtl", "30 * 24 * 60 * 60 * 1000", method, true))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("softTtl");
  }

  @Test
  @DisplayName("a constant expression that cannot be evaluated names its role and method")
  void constantEvaluationFailureNamesTheAttribute() {
    Method method = method("noArgs");

    assertThatThrownBy(() -> ttl("hardTtl", "1 / 0", method, false))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("hardTtl")
      .hasMessageContaining("cannot be evaluated at startup")
      .hasMessageContaining(method.toString());
  }

  @Test
  @DisplayName("the disable sentinel is recognized on a folded constant, not on a dynamic expression")
  void theDisableSentinelIsRecognizedOnlyOnConstants() {
    Method method = method("noArgs");

    CachePlan.Ttl literal = ttl("softTtl", "-1", method, true);
    assertThat(literal.isConstant()).isTrue();
    assertThat(literal.evaluate(null)).isEqualTo(CachePlan.Ttl.DISABLE);

    CachePlan.Ttl folded = ttl("softTtl", "-1 + 0", method, true);
    assertThat(folded.isConstant()).as("a folded expression is a constant").isTrue();
    assertThat(folded.evaluate(null)).isEqualTo(CachePlan.Ttl.DISABLE);
  }

  /**
   * A hard TTL always expires, so the soft window's sentinel is a typo for one of the two values a
   * declaration can mean. Folding it into "inherit" would turn an explicit "off" into a lifetime
   * nobody declared and only show up as an entry outliving its author's intent.
   */
  @Test
  @DisplayName("a hard TTL refuses the disable sentinel instead of reading it as inherit")
  void aHardTtlRefusesTheDisableSentinel() {
    Method method = method("noArgs");

    assertThatThrownBy(() -> ttl("hardTtl", "-1", method, false))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("hardTtl")
      .hasMessageContaining("cannot be disabled")
      .hasMessageContaining("use 0 to inherit");
    assertThatThrownBy(() -> ttl("hardTtl", "0 - 1", method, false))
      .as("a folded expression reaches the same rule")
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot be disabled");
    assertThatThrownBy(() -> ttl("hardTtl", "-2", method, false))
      .as("every other negative is refused too")
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("negative");
  }

  @Test
  @DisplayName("a dynamic TTL above the packed ceiling fails with IllegalStateException naming role and method")
  void dynamicOutOfRangeTtlThrowsIllegalState() {
    Method method = method("oneArg", String.class);
    CachePlan.Ttl dynamicHard = ttl("hardTtl", "#p0", method, false);
    ZetaEvaluationContext context = ZetaEvaluationContext.create(
      null,
      Fixture.class,
      method,
      new Object[] { 3_000_000_000_000L },
      bindings(method),
      SUPPORT,
      false
    );

    assertThatThrownBy(() -> dynamicHard.evaluate(context))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("hardTtl")
      .hasMessageContaining(method.toString());
  }

  @Test
  @DisplayName("a read policy carries the declared stale policy and report flag")
  void readPolicyCarriesTheDeclaredKnobs() {
    GetPolicy policy = CachePlan.readPolicy(false, StalePolicy.RETURN, false);

    assertThat(policy.stalePolicy()).isEqualTo(StalePolicy.RETURN);
    assertThat(policy.report()).isFalse();
    assertThat(policy.callerRunsLoader()).as("an annotation read keeps the body on the caller thread").isTrue();
  }

  @Test
  @DisplayName("a disabled soft window overrides the declared stale policy")
  void disabledSoftWindowForcesReturn() {
    // REVALIDATE is refused when the plan is built; the policy helper still forces RETURN.
    assertThat(CachePlan.readPolicy(true, StalePolicy.SOFT_REFRESH, true).stalePolicy()).isEqualTo(StalePolicy.RETURN);
  }

  @Test
  @DisplayName("a literal key folds even when the method has parameters")
  void literalKeyFoldsWithParameters() {
    Method method = method("twoArgs", String.class, String.class);
    CachePlan.Key key = CachePlan.Key.of(method, compiled("'global'", method), bindings(method), "cache key", null);

    assertThat(key.resolve(new Object[] { "a", "b" }, null)).isEqualTo("global");
  }

  @Test
  @DisplayName("a constant key that resolves to null fails resolution")
  void nullConstantKeyFails() {
    Method method = method("noArgs");

    assertThatThrownBy(() -> CachePlan.Key.of(method, compiled("null", method), bindings(method), "cache key", null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
  }

  @Test
  @DisplayName("a missing key expression is a declaration error, not an empty shared key")
  void absentKeyExpressionFails() {
    Method method = method("oneArg", String.class);

    assertThatThrownBy(() -> CachePlan.Key.of(method, CompiledExpression.ABSENT, bindings(method), "cache key", null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("no key expression");
  }

  @Test
  @DisplayName("a null argument yields a null key and only the resolving caller decides it is fatal")
  void nullArgumentYieldsANullKey() {
    Method method = method("oneArg", String.class);
    CachePlan.Key key = CachePlan.Key.of(method, compiled("#p0", method), bindings(method), "cache key", null);

    assertThat(key.resolveOrNull(new Object[] { null }, null)).isNull();
    assertThatThrownBy(() -> key.resolve(new Object[] { null }, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
  }

  @Test
  @DisplayName("a container key result is refused instead of stringified into an identity hash")
  void containerKeyIsRefused() {
    Method method = method("oneArg", String.class);
    CachePlan.Key key = CachePlan.Key.of(method, compiled("#p0", method), bindings(method), "cache key", null);

    assertThatThrownBy(() -> key.resolve(new Object[] { List.of("a") }, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("container");
    assertThatThrownBy(() -> key.resolve(new Object[] { Map.of("a", "b") }, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("container");
    assertThatThrownBy(() -> key.resolve(new Object[] { new String[] { "a" } }, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("container");
  }

  @Test
  @DisplayName("a blank key result is refused instead of addressing one shared entry")
  void blankKeyIsRefused() {
    Method method = method("oneArg", String.class);
    CachePlan.Key key = CachePlan.Key.of(method, compiled("#p0", method), bindings(method), "cache key", null);

    assertThatThrownBy(() -> key.resolve(new Object[] { "   " }, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("blank");
  }

  @Test
  @DisplayName("a Long and an Integer that print the same address one flat key")
  void numbersShareOneTextKey() {
    Method method = method("oneArg", String.class);
    CachePlan.Key key = CachePlan.Key.of(method, compiled("#p0", method), bindings(method), "cache key", null);

    assertThat(key.resolve(new Object[] { 42L }, null)).isEqualTo("42");
    assertThat(key.resolve(new Object[] { 42 }, null)).isEqualTo("42");
  }

  @Test
  @DisplayName("a dynamic Duration SpEL expression evaluates to milliseconds for a write policy")
  void dynamicDurationExpressionEvaluates() {
    Method method = method("oneArg", String.class);
    CachePlan.Ttl dynamicHard = ttl("hardTtl", "#p0", method, false);
    CachePlan.Ttl dynamicSoft = ttl("softTtl", "T(java.time.Duration).ofSeconds(5)", method, true);
    ZetaEvaluationContext context = ZetaEvaluationContext.create(
      null,
      Fixture.class,
      method,
      new Object[] { Duration.ofMinutes(2) },
      bindings(method),
      SUPPORT,
      false
    );

    assertThat(dynamicHard.evaluate(context)).isEqualTo(120_000L);
    assertThat(dynamicSoft.evaluate(null)).isEqualTo(5_000L);

    CachePlan.Write.Store store = CachePlan.Write.Store.of(
      CachePlan.Key.of(method, compiled("'users:' + #p0", method), bindings(method), "cache key", null),
      CompiledExpression.ABSENT,
      CompiledExpression.ABSENT,
      dynamicHard,
      dynamicSoft,
      true,
      false
    );
    CachePlan.Write write = CachePlan.Write.of(method, bindings(method), List.of(store), List.of(), false);
    assertThat(write.stores()).hasSize(1);
    assertThat(store.policy(context)).isEqualTo(PutPolicy.fromDeclared(120_000L, 5_000L, true, false));
  }

  @Test
  @DisplayName("keys accepts 1024 distinct keys followed by a duplicate or null")
  void keysLimitCountsDistinctKeys() {
    Method method = method("oneArg", String.class);
    Operation operation = keysOperation(method);
    List<Long> ids = new ArrayList<>();
    for (long i = 0; i < 1024; i++) {
      ids.add(i);
    }
    ids.add(0L);
    ids.add(null);

    assertThat((List<?>) operation.resolve(method, new Object[] { ids }, null, false)).hasSize(1024);
  }

  @Test
  @DisplayName("keys rejects 1025 distinct keys")
  void keysRejectsTheNextDistinctKey() {
    Method method = method("oneArg", String.class);
    Operation operation = keysOperation(method);
    List<Long> ids = new ArrayList<>();
    for (long i = 0; i <= 1024; i++) {
      ids.add(i);
    }

    assertThatThrownBy(() -> operation.resolve(method, new Object[] { ids }, null, false))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("more than 1024 keys");
  }

  @Test
  @DisplayName("the three removal phases are fixed at resolution, not per call")
  void operationPhaseIsFixedAtResolution() {
    Method method = method("oneArg", String.class);

    Operation immediate = Operation.prefix(
      CachePlan.Key.of(method, compiled("'users:'", method), bindings(method), "cache key", null),
      InvalidatePolicy.immediate(),
      CompiledExpression.ABSENT,
      true
    );
    Operation immediatePostBody = Operation.single(
      CachePlan.Key.of(method, compiled("'users:' + #p0", method), bindings(method), "cache key", null),
      InvalidatePolicy.immediate(),
      CompiledExpression.ABSENT,
      false
    );
    Operation preResolve = Operation.single(
      CachePlan.Key.of(method, compiled("'users:' + #p0", method), bindings(method), "cache key", null),
      InvalidatePolicy.defaults(),
      CompiledExpression.ABSENT,
      false
    );
    Operation afterBody = Operation.single(
      CachePlan.Key.of(method, compiled("'users:' + #result.id", method), bindings(method), "cache key", null),
      InvalidatePolicy.defaults(),
      CompiledExpression.ABSENT,
      false
    );
    Operation conditioned = Operation.keys(
      compiled("#p0", method),
      0,
      InvalidatePolicy.defaults(),
      compiled("#p0 != null", method),
      null,
      false
    );

    assertThat(immediate.phase()).as("beforeInvocation runs before the body").isEqualTo(Phase.BEFORE_BODY);
    assertThat(immediatePostBody.phase())
      .as("immediate without beforeInvocation stays post-body")
      .isEqualTo(Phase.PRE_RESOLVE_POST_APPLY);
    assertThat(preResolve.phase())
      .as("a result-independent key resolves before the body and applies after it")
      .isEqualTo(Phase.PRE_RESOLVE_POST_APPLY);
    assertThat(afterBody.phase()).as("#result forces the post-body phase").isEqualTo(Phase.AFTER_BODY);
    assertThat(conditioned.phase())
      .as("a condition always defers resolution past the body")
      .isEqualTo(Phase.AFTER_BODY);
  }

  private static Operation keysOperation(Method method) {
    return Operation.keys(
      compiled("#p0", method),
      0,
      InvalidatePolicy.localOnly(),
      CompiledExpression.ABSENT,
      null,
      false
    );
  }

  private static CachePlan.Ttl ttl(String role, String raw, Method method, boolean disableAllowed) {
    return CachePlan.Ttl.of(role, raw, PARSER, SUPPORT.emptyContext(), method, bindings(method), true, disableAllowed);
  }

  private static CompiledExpression compiled(String raw, Method method) {
    return CompiledExpression.of(
      raw,
      PARSER,
      SUPPORT.emptyContext(),
      "cache key",
      method,
      bindings(method),
      true,
      true
    );
  }

  private static ParameterBindings bindings(Method method) {
    return ParameterBindings.of(Fixture.class, method, null);
  }

  private static Method method(String name, Class<?>... parameterTypes) {
    try {
      return Fixture.class.getMethod(name, parameterTypes);
    } catch (NoSuchMethodException e) {
      throw new AssertionError(e);
    }
  }

  @SuppressWarnings("unused")
  public static final class Fixture {

    public void noArgs() {}

    public void oneArg(String id) {}

    public void twoArgs(String id, String name) {}
  }
}
