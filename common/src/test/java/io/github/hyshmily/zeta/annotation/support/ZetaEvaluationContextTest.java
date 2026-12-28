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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.io.Serializable;
import java.lang.reflect.Method;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.DefaultParameterNameDiscoverer;
import org.springframework.core.ParameterNameDiscoverer;
import org.springframework.expression.spel.standard.SpelExpression;
import org.springframework.expression.spel.standard.SpelExpressionParser;

@ZetaUnitTest
@DisplayName("ZetaEvaluationContext")
class ZetaEvaluationContextTest {

  private final SpelExpressionParser parser = new SpelExpressionParser();

  private final ParameterNameDiscoverer parameterNames = new DefaultParameterNameDiscoverer();

  private final Fixture target = new Fixture();

  private final Object[] arguments = { "ACME", 7 };

  private final ZetaEvaluationContext.ExpressionSupport support = ZetaEvaluationContext.ExpressionSupport.defaults();

  private Method method;

  @BeforeEach
  void setUp() throws NoSuchMethodException {
    method = Fixture.class.getMethod("find", String.class, int.class);
  }

  static class Fixture {

    public String find(String id, int limit) {
      return id + ":" + limit;
    }

    public String empty() {
      return "empty";
    }

    public String join(String... ids) {
      return String.join(",", ids);
    }

    public String merge(String[] left, String[] right) {
      return String.join(",", left) + "|" + String.join(",", right);
    }

    public String echo(Serializable... values) {
      return String.join(",", java.util.Arrays.stream(values).map(Object::toString).toList());
    }
  }

  private ParameterBindings bindings(Method method) {
    return ParameterBindings.of(Fixture.class, method, parameterNames.getParameterNames(method));
  }

  private ZetaEvaluationContext context() {
    return context(method, arguments, support);
  }

  private ZetaEvaluationContext context(Method method, Object[] args, ZetaEvaluationContext.ExpressionSupport support) {
    return ZetaEvaluationContext.create(target, Fixture.class, method, args, bindings(method), support, true);
  }

  private static ZetaEvaluationContext.Root root(ZetaEvaluationContext context) {
    return (ZetaEvaluationContext.Root) context.getRootObject().getValue();
  }

  private Object evaluate(String expression) {
    return parser.parseExpression(expression).getValue(context());
  }

  @Test
  @DisplayName("#root exposes methodName, args, target and targetClass but not the Method object")
  void rootExposesTheInvocation() {
    ZetaEvaluationContext context = context();

    assertThat(parser.parseExpression("#root.methodName").getValue(context)).isEqualTo("find");
    assertThatThrownBy(() -> parser.parseExpression("#root.method").getValue(context))
      .isInstanceOf(org.springframework.expression.spel.SpelEvaluationException.class)
      .hasMessageContaining("method");
    assertThat(parser.parseExpression("#root.args[0]").getValue(context)).isEqualTo("ACME");
    assertThat(parser.parseExpression("#root.args[1]").getValue(context)).isEqualTo(7);
    assertThat(parser.parseExpression("#root.target").getValue(context)).isSameAs(target);
    assertThat(parser.parseExpression("#root.targetClass").getValue(context)).isSameAs(Fixture.class);
    assertThat(root(context)).isSameAs(context.getRootObject().getValue());
  }

  @Test
  @DisplayName("arguments bind by parameter name and by #p0/#a0")
  void argumentsBindByNameAndPosition() {
    assertThat(evaluate("#id")).isEqualTo("ACME");
    assertThat(evaluate("#limit")).isEqualTo(7);
    assertThat(evaluate("#p0")).isEqualTo("ACME");
    assertThat(evaluate("#a0")).isEqualTo("ACME");
    assertThat(evaluate("#p1")).isEqualTo(7);
    assertThat(evaluate("#a1")).isEqualTo(7);
  }

  @Test
  @DisplayName("bindResult binds #result without replacing the root")
  void bindResultBindsResult() {
    ZetaEvaluationContext context = context().bindResult("loaded");

    assertThat(parser.parseExpression("#result").getValue(context)).isEqualTo("loaded");
    assertThat(parser.parseExpression("#root.methodName").getValue(context)).isEqualTo("find");
  }

  @Test
  @DisplayName("bindResult(null) binds a null result")
  void bindResultBindsNull() {
    ZetaEvaluationContext context = context().bindResult(null);

    assertThat(parser.parseExpression("#result").getValue(context)).isNull();
    assertThat(parser.parseExpression("#root.methodName").getValue(context)).isEqualTo("find");
  }

  @Test
  @DisplayName("a context that needs no root reports TypedValue.NULL and still resolves parameters")
  void rootIsOmittedWhenNoExpressionReadsIt() {
    ZetaEvaluationContext context = ZetaEvaluationContext.create(
      target,
      Fixture.class,
      method,
      arguments,
      bindings(method),
      support,
      false
    );

    assertThat(context.getRootObject()).isSameAs(org.springframework.expression.TypedValue.NULL);
    assertThat(parser.parseExpression("#id").getValue(context)).isEqualTo("ACME");
    assertThat(parser.parseExpression("#result").getValue(context)).isNull();
  }

  @Test
  @DisplayName("a result-only context resolves #result and leaves every other variable unbound")
  void resultOnlyContextResolvesTheResult() {
    ZetaEvaluationContext context = ZetaEvaluationContext.forResult("loaded", support);

    assertThat(parser.parseExpression("#result").getValue(context)).isEqualTo("loaded");
    assertThat(parser.parseExpression("#id").getValue(context)).isNull();
    assertThat(context.getRootObject()).isSameAs(org.springframework.expression.TypedValue.NULL);
  }

  @Test
  @DisplayName("the context rejects variable writes")
  void setVariableIsRejected() {
    ZetaEvaluationContext context = context();

    assertThatThrownBy(() -> context.setVariable("id", null))
      .isInstanceOf(UnsupportedOperationException.class)
      .hasMessageContaining("read-only");
  }

  @Test
  @DisplayName("a compiled expression evaluates against the context interface")
  void compiledExpressionEvaluates() {
    SpelExpression expression = (SpelExpression) parser.parseExpression("#p1 + 1");
    assertThat(expression.getValue(context())).isEqualTo(8);

    assertThat(expression.compileExpression()).isTrue();
    assertThat(expression.getValue(context())).isEqualTo(8);
  }

  @Test
  @DisplayName("reflection caches are shared within one support and isolated between supports")
  void reflectionAccessorsAreSharedWithinSupport() {
    assertThat(context().getPropertyAccessors()).isSameAs(context().getPropertyAccessors());
    assertThat(context().getMethodResolvers()).isSameAs(context().getMethodResolvers());

    ZetaEvaluationContext.ExpressionSupport other = ZetaEvaluationContext.ExpressionSupport.defaults();
    ZetaEvaluationContext otherContext = context(method, arguments, other);

    assertThat(otherContext.getPropertyAccessors()).isNotSameAs(context().getPropertyAccessors());
    assertThat(otherContext.getMethodResolvers()).isNotSameAs(context().getMethodResolvers());
  }

  @Test
  @DisplayName("getArgs returns a defensive copy: an expression cannot mutate the invocation arguments")
  void getArgsReturnsACopy() {
    ZetaEvaluationContext context = context();

    Object[] exposed = root(context).getArgs();
    assertThat(exposed).isNotSameAs(arguments);

    exposed[0] = "mutated";

    assertThat(arguments[0]).isEqualTo("ACME");
    assertThat(root(context).getArgs()[0]).isEqualTo("ACME");
  }

  @Test
  @DisplayName("getArgs returns the empty argument array as-is: there is nothing to copy")
  void getArgsReusesTheEmptyArray() throws NoSuchMethodException {
    Method empty = Fixture.class.getMethod("empty");
    Object[] noArgs = new Object[0];
    ZetaEvaluationContext context = context(empty, noArgs, support);

    assertThat(root(context).getArgs()).isSameAs(noArgs);
  }

  /** A bean whose static {@code getName()} must never answer a property read. */
  static class Named {

    @SuppressWarnings("checkstyle:StaticVariableName")
    public static String label = "static-field";

    public String load(String id) {
      return id;
    }

    public static String getName() {
      return "static-name";
    }
  }

  private ZetaEvaluationContext namedContext() throws NoSuchMethodException {
    Method load = Named.class.getMethod("load", String.class);
    Named named = new Named();
    return ZetaEvaluationContext.create(
      named,
      Named.class,
      load,
      new Object[] { "x" },
      ParameterBindings.of(Named.class, load, new String[] { "id" }),
      support,
      true
    );
  }

  @Test
  @DisplayName("a Class target answers its own name, never a static getName() of the target class")
  void classTargetIsNotHijackedByAStaticGetter() throws NoSuchMethodException {
    ZetaEvaluationContext context = namedContext();

    assertThat(parser.parseExpression("#root.targetClass.name").getValue(context)).isEqualTo(Named.class.getName());
    assertThat(parser.parseExpression("#root.targetClass.simpleName").getValue(context)).isEqualTo("Named");
  }

  @Test
  @DisplayName("a vararg parameter binds the remaining arguments as one array")
  void varargsBindAsOneArray() throws NoSuchMethodException {
    Method join = Fixture.class.getMethod("join", String[].class);
    ZetaEvaluationContext context = context(join, new Object[] { "a", "b" }, support);

    assertThat((Object[]) parser.parseExpression("#ids").getValue(context)).containsExactly("a", "b");
    assertThat((Object[]) parser.parseExpression("#p0").getValue(context)).containsExactly("a", "b");
  }

  @Test
  @DisplayName("expanded varargs bind as component arrays for zero, one and many values")
  void expandedVarargsBindAsComponentArrays() throws NoSuchMethodException {
    Method join = Fixture.class.getMethod("join", String[].class);
    String[] names = parameterNames.getParameterNames(join);

    ZetaEvaluationContext none = varargsContext(join, names, new Object[0]);
    assertThat((Object[]) parser.parseExpression("#ids").getValue(none)).isEmpty();

    ZetaEvaluationContext one = varargsContext(join, names, new Object[] { "a" });
    assertThat((Object[]) parser.parseExpression("#ids").getValue(one)).containsExactly("a");

    String[] packed = { "a", "b" };
    ZetaEvaluationContext packedContext = varargsContext(join, names, new Object[] { packed });
    assertThat(parser.parseExpression("#ids").getValue(packedContext)).isSameAs(packed);
  }

  @Test
  @DisplayName("a generic interface's erased Object[] varargs tail is copied to the declared component type")
  void erasedVarargsAreCopiedToTheComponentType() throws NoSuchMethodException {
    Method join = Fixture.class.getMethod("join", String[].class);
    Object[] erased = { new Object[] { "a", "b" } };
    ZetaEvaluationContext context = varargsContext(join, parameterNames.getParameterNames(join), erased);

    Object value = parser.parseExpression("#ids").getValue(context);
    assertThat(value).isInstanceOf(String[].class);
    assertThat((String[]) value).containsExactly("a", "b");
  }

  /**
   * Every array is {@link Serializable}, so testing the component type with {@code isInstance}
   * mistakes the erased {@code Object[]} container for one element of a {@code Serializable...}
   * method.
   */
  @Test
  @DisplayName("an erased Object[] varargs tail under a Serializable bound resolves to the declared array")
  void serializableBoundArraysAreNormalized() throws NoSuchMethodException {
    Method echo = Fixture.class.getMethod("echo", Serializable[].class);
    Object[] erased = { new Object[] { "a", "b" } };

    ZetaEvaluationContext context = context(echo, erased, support);
    assertThat(parser.parseExpression("#p0").getValue(context)).isInstanceOf(Serializable[].class);
  }

  private ZetaEvaluationContext varargsContext(Method join, String[] names, Object[] args) {
    return ZetaEvaluationContext.create(
      target,
      Fixture.class,
      join,
      args,
      ParameterBindings.of(Fixture.class, join, names),
      support,
      true
    );
  }
}
