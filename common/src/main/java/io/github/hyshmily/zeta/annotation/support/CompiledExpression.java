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

import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Method;
import lombok.Getter;
import org.jspecify.annotations.Nullable;
import org.springframework.core.convert.TypeDescriptor;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.spel.SpelNode;
import org.springframework.expression.spel.ast.*;
import org.springframework.expression.spel.standard.SpelExpression;
import org.springframework.expression.spel.standard.SpelExpressionParser;

/**
 * A SpEL expression compiled once per method, or the shared {@link #ABSENT} marker.
 *
 * <p>The expression is parsed at resolution time so syntax errors fail bean creation early. Static
 * AST inspection also validates variable references: every {@code #name} must be {@code #result}
 * (when the phase binds a result), {@code #this}/{@code #root}, or a parameter declared by the
 * method. A misspelt variable is treated as a configuration error rather than a runtime {@code null}.
 *
 * <p>Evaluation is a pure function of the invocation. Assignment, increment/decrement and function
 * references are rejected while parsing — the contexts this layer evaluates with are read-only and
 * register no functions — so a state-mutating typo fails bean creation instead of the first call.
 * Runtime failures propagate to the caller instead of being swallowed into default answers.
 *
 * <p>A guard whose whole AST compares one parameter ({@code #id != null}, {@code #id == null},
 * {@code #flag}, {@code !#flag}, or an {@code &&} chain of those) compiles to a {@link
 * DirectPredicate}: the check reads one argument slot and answers a boolean, without building an
 * evaluation context, walking the AST, or coercing a value. A boxed {@code Boolean} qualifies only
 * as the whole guard, where a {@code null} argument answers {@code false} exactly as the top-level
 * SpEL evaluation does; as an operand of {@code &&} it stays on the interpreter, which fails on a
 * {@code null} operand instead of answering {@code false}.
 */
@Internal
public final class CompiledExpression {

  private static final TypeDescriptor BOOLEAN_TYPE = TypeDescriptor.valueOf(Boolean.class);
  private static final TypeDescriptor NUMBER_TYPE = TypeDescriptor.valueOf(Number.class);

  /** The shared absent expression marker. */
  public static final CompiledExpression ABSENT = new CompiledExpression(
    null,
    null,
    null,
    false,
    false,
    false,
    false,
    false,
    null,
    null
  );

  private final @Nullable String raw;
  private final @Nullable Expression expression;

  /** The read-only context of the owning resolver, used when a phase passes none. */
  private final @Nullable EvaluationContext emptyContext;

  private final boolean referencesResult;
  private final boolean referencesInvocationContext;

  /** Whether the AST reaches {@code #root}/{@code #this} explicitly or through an implicit member access. */
  private final boolean referencesRoot;

  /** Whether the AST is free of every node that can only be evaluated at runtime.
   * -- GETTER --
   *  Returns whether this expression is present and evaluates from literals and operators alone.
   * <p>A pure constant reads no variable, bean, type, constructor, function, property, method or
   * collection element of the invocation, so resolution can evaluate it once and store the result.
   *
   * @return {@code true} if the expression can be evaluated at resolution time
   */
  @Getter
  private final boolean pureConstant;

  private final boolean wholeRootArgs;
  private final @Nullable String singleVariable;

  /**
   * The argument-only form of this guard when the whole AST is a parameter comparison, or {@code
   * null} when the guard must be evaluated by SpEL.
   */
  private final @Nullable DirectPredicate directPredicate;

  /**
   * Creates a compiled expression instance with precomputed static analysis facts.
   *
   * @param raw                         the stripped expression text, or {@code null} when absent
   * @param expression                  the parsed SpEL expression, or {@code null} when absent
   * @param emptyContext                the owning resolver's context-free context, or {@code null}
   *                                    for {@link #ABSENT}
   * @param referencesResult            whether {@code #result} is referenced
   * @param referencesInvocationContext whether non-result invocation state or beans are referenced
   * @param referencesRoot              whether {@code #root}/{@code #this} is referenced, explicitly
   *                                    or through an implicit root member access
   * @param pureConstant                whether the AST holds only literals and operators
   * @param wholeRootArgs               whether the entire AST is exactly {@code #root.args}
   * @param singleVariable              the variable name if the entire AST is a single variable
   *                                    reference, or {@code null} otherwise
   * @param directPredicate             the argument-only guard form, or {@code null}
   */
  private CompiledExpression(
    @Nullable String raw,
    @Nullable Expression expression,
    @Nullable EvaluationContext emptyContext,
    boolean referencesResult,
    boolean referencesInvocationContext,
    boolean referencesRoot,
    boolean pureConstant,
    boolean wholeRootArgs,
    @Nullable String singleVariable,
    @Nullable DirectPredicate directPredicate
  ) {
    this.raw = raw;
    this.expression = expression;
    this.emptyContext = emptyContext;
    this.referencesResult = referencesResult;
    this.referencesInvocationContext = referencesInvocationContext;
    this.referencesRoot = referencesRoot;
    this.pureConstant = pureConstant;
    this.wholeRootArgs = wholeRootArgs;
    this.singleVariable = singleVariable;
    this.directPredicate = directPredicate;
  }

  /**
   * Compiles and statically validates one annotation expression attribute.
   *
   * @param raw           the raw attribute text; {@code null} or blank yields {@link #ABSENT}
   * @param parser        the shared SpEL parser
   * @param emptyContext  the owning resolver's context-free context
   * @param role          the attribute name used in diagnostic messages
   * @param method        the annotated method
   * @param bindings      the method's parameter slot table
   * @param resultAllowed whether {@code #result} is allowed in this evaluation phase
   * @return the compiled expression, or {@link #ABSENT} when {@code raw} is {@code null} or blank
   * @throws IllegalStateException if the expression cannot be parsed or references an invalid variable
   */
  public static CompiledExpression of(
    @Nullable String raw,
    SpelExpressionParser parser,
    EvaluationContext emptyContext,
    String role,
    Method method,
    ParameterBindings bindings,
    boolean resultAllowed
  ) {
    String text = raw == null ? null : raw.strip();
    if (text == null || text.isEmpty()) {
      return ABSENT;
    }

    Expression expression = parse(text, parser, role, method);
    if (expression instanceof SpelExpression spel) {
      SpelNode root = spel.getAST();
      inspect(root);
      AstInspector inspector = new AstInspector(text, role, method, bindings, resultAllowed);
      inspector.inspect(root, false, false);
      String singleVariable = root instanceof VariableReference ref ? variableName(ref) : null;
      boolean pure =
        !inspector.referencesResult && !inspector.referencesInvocationContext && !inspector.referencesRuntimeCall;
      DirectPredicate predicate =
        inspector.referencesResult || inspector.referencesRoot ? null : extractPredicate(root, method, bindings, true);
      return new CompiledExpression(
        text,
        expression,
        emptyContext,
        inspector.referencesResult,
        inspector.referencesInvocationContext,
        inspector.referencesRoot,
        pure,
        isWholeRootArgs(root),
        singleVariable,
        predicate
      );
    }

    // Non-SpelExpression fallback: conservatively assume invocation context is required.
    return new CompiledExpression(text, expression, emptyContext, false, true, true, false, false, null, null);
  }

  /**
   * Returns whether this expression is present (i.e., configured with non-blank text).
   *
   * @return {@code true} if an expression is present
   */
  public boolean present() {
    return expression != null;
  }

  /**
   * Returns whether this expression is absent so every query behaves as if unconfigured.
   *
   * @return {@code true} if no expression is configured
   */
  public boolean absent() {
    return expression == null;
  }

  /**
   * Returns the stripped attribute text.
   *
   * @return the expression text, or {@code null} when absent
   */
  public @Nullable String raw() {
    return raw;
  }

  /**
   * Returns whether evaluating this expression requires a per-invocation {@link EvaluationContext}.
   *
   * @return {@code true} if the expression is present and depends on {@code #result}, invocation
   *         state, or bean references
   */
  public boolean needsContext() {
    return expression != null && (referencesResult || referencesInvocationContext);
  }

  /**
   * Returns whether evaluating this guard needs a per-invocation context: the expression is present,
   * reads invocation state, and has no {@link DirectPredicate} that answers from the arguments
   * alone.
   *
   * <p>A condition-only guard such as {@code #id != null} reports {@code false}, so a cache read
   * resolves its key without building a root, a context or a {@code TypedValue}.
   *
   * @return {@code true} if a guard evaluation must run through SpEL with a context
   */
  public boolean needsGuardContext() {
    return directPredicate == null && needsContext();
  }

  /**
   * Returns whether this expression references {@code #result}.
   *
   * @return {@code true} if {@code #result} appears in the AST
   */
  public boolean referencesResult() {
    return referencesResult;
  }

  /**
   * Returns whether this expression depends on invocation state other than {@code #result}, such as
   * a parameter variable, {@code #root}/{@code #this}, an implicit root property/method/indexer
   * access.
   *
   * @return {@code true} if non-result invocation context is referenced
   */
  public boolean referencesInvocationContext() {
    return referencesInvocationContext;
  }

  /**
   * Returns whether evaluating this expression needs the {@code #root} object, either because it
   * names {@code #root}/{@code #this} or because it accesses a member of the implicit root. A
   * parameter-only expression answers {@code false}, so its evaluation context can
   * omit the root and the {@code TypedValue} wrapper entirely.
   *
   * @return {@code true} if the expression reads the invocation root
   */
  public boolean referencesRoot() {
    return referencesRoot;
  }

  /**
   * Returns whether the entire AST is exactly {@code #root.args}.
   *
   * @return {@code true} if the expression is precisely {@code #root.args}
   */
  public boolean wholeRootArgs() {
    return wholeRootArgs;
  }

  /**
   * Resolves the zero-based parameter slot selected directly as a single value by this key
   * expression, or {@code -1} if the expression does not map to a single parameter slot.
   *
   * <p>When the expression is absent, {@code eachKey} is {@code false}, and the method has a single
   * non-varargs parameter, slot {@code 0} is selected implicitly.
   *
   * @param method   the annotated method
   * @param bindings the method's parameter slot table
   * @param eachKey  whether the key is expanded to one key per element
   * @return the zero-based parameter slot, or {@code -1}
   */
  public int singleArgumentSlot(Method method, ParameterBindings bindings, boolean eachKey) {
    int slot = singleVariable == null ? -1 : bindings.slotOf(singleVariable);
    if (slot < 0 && !eachKey && absent() && method.getParameterCount() == 1 && !method.isVarArgs()) {
      return 0;
    }
    return slot;
  }

  /**
   * Resolves the zero-based parameter slot that may be read directly without SpEL evaluation,
   * excluding a varargs tail parameter which must go through SpEL so the expanded array is preserved.
   *
   * @param method   the annotated method
   * @param bindings the method's parameter slot table
   * @param eachKey  whether the key is expanded to one key per element
   * @return the zero-based parameter slot, or {@code -1}
   */
  public int directArgumentSlot(Method method, ParameterBindings bindings, boolean eachKey) {
    int slot = singleArgumentSlot(method, bindings, eachKey);
    return slot >= 0 && method.isVarArgs() && slot == method.getParameterCount() - 1 ? -1 : slot;
  }

  /**
   * Evaluates this expression against the given context.
   *
   * @param context the phase context, or {@code null} when the expression reads no invocation state
   * @return the evaluated value, or {@code null} if absent or the expression evaluates to {@code null}
   */
  public @Nullable Object getValue(@Nullable EvaluationContext context) {
    Expression expr = this.expression;
    return expr == null ? null : expr.getValue(resolveContext(context));
  }

  /**
   * Evaluates this expression and reads the result as a number, converting only when the value is
   * not already one.
   *
   * @param context the phase context, or {@code null} when the expression reads no invocation state
   * @return the evaluated number, or {@code null} if absent or the expression evaluates to {@code null}
   */
  public @Nullable Number getNumber(@Nullable EvaluationContext context) {
    Expression expr = this.expression;
    if (expr == null) {
      return null;
    }
    EvaluationContext ctx = resolveContext(context);
    Object value = expr.getValue(ctx);
    if (value == null || value instanceof Number) {
      return (Number) value;
    }
    return (Number) ctx.getTypeConverter().convertValue(value, TypeDescriptor.forObject(value), NUMBER_TYPE);
  }

  /**
   * Evaluates an admission guard: an absent guard admits, while a {@code null} or non-true answer
   * denies admission.
   *
   * @param context the phase context, or {@code null} when the guard reads no invocation state
   * @return {@code true} if the guarded operation may proceed
   */
  public boolean evalAdmission(@Nullable EvaluationContext context) {
    Expression expr = this.expression;
    return expr == null || evaluatesTrue(expr, context);
  }

  /**
   * Evaluates an admission guard against the invocation arguments, answering from the compiled
   * predicate when the whole guard is a parameter comparison.
   *
   * @param args    the invocation arguments
   * @param context the phase context, or {@code null} when the guard reads no invocation state
   * @return {@code true} if the guarded operation may proceed
   */
  public boolean evalAdmission(Object[] args, @Nullable EvaluationContext context) {
    DirectPredicate predicate = this.directPredicate;
    if (predicate != null) {
      return predicate.test(args);
    }
    Expression expr = this.expression;
    return expr == null || evaluatesTrue(expr, context);
  }

  /**
   * Evaluates a veto guard: an absent guard does not veto, and a {@code null} or non-true answer
   * does not veto either.
   *
   * @param context the phase context, or {@code null} when the guard reads no invocation state
   * @return {@code true} if the guard vetoes the operation
   */
  public boolean evalVeto(@Nullable EvaluationContext context) {
    Expression expr = this.expression;
    return expr != null && evaluatesTrue(expr, context);
  }

  /**
   * Evaluates a veto guard against the invocation arguments, answering from the compiled predicate
   * when the whole guard is a parameter comparison.
   *
   * @param args    the invocation arguments
   * @param context the phase context, or {@code null} when the guard reads no invocation state
   * @return {@code true} if the guard vetoes the operation
   */
  public boolean evalVeto(Object[] args, @Nullable EvaluationContext context) {
    DirectPredicate predicate = this.directPredicate;
    if (predicate != null) {
      return predicate.test(args);
    }
    Expression expr = this.expression;
    return expr != null && evaluatesTrue(expr, context);
  }

  /**
   * Evaluates a non-null expression as a boolean condition.
   *
   * @param expression the parsed expression to evaluate
   * @param context    the evaluation context, or {@code null} when the expression reads no
   *                   invocation state
   * @return {@code true} only if the expression evaluates to {@link Boolean#TRUE}
   */
  private boolean evaluatesTrue(Expression expression, @Nullable EvaluationContext context) {
    EvaluationContext ctx = resolveContext(context);
    Object value = expression.getValue(ctx);
    if (value instanceof Boolean bool) {
      return bool;
    }
    if (value == null) {
      return false;
    }
    return Boolean.TRUE.equals(
      ctx.getTypeConverter().convertValue(value, TypeDescriptor.forObject(value), BOOLEAN_TYPE)
    );
  }

  /**
   * Returns the provided context or falls back to the owning resolver's context-free context.
   *
   * @param context the nullable evaluation context
   * @return a non-null evaluation context
   */
  private EvaluationContext resolveContext(@Nullable EvaluationContext context) {
    if (context != null) {
      return context;
    }
    EvaluationContext fallback = emptyContext;
    if (fallback == null) {
      throw new IllegalStateException("no evaluation context is available for this expression");
    }
    return fallback;
  }

  /**
   * Parses raw SpEL text and wraps parser failures in a descriptive {@link IllegalStateException}.
   *
   * @param text   the stripped SpEL text
   * @param parser the SpEL parser
   * @param role   the attribute name for diagnostics
   * @param method the annotated method
   * @return the parsed {@link Expression}
   * @throws IllegalStateException if parsing fails
   */
  private static Expression parse(String text, SpelExpressionParser parser, String role, Method method) {
    try {
      return parser.parseExpression(text);
    } catch (RuntimeException e) {
      throw new IllegalStateException(role + " '" + text + "' cannot be parsed for " + method, e);
    }
  }

  /**
   * Rejects every node that names a type, builds an object, or reads a bean from the context.
   *
   * <p>These three node kinds are the only ways an expression can reach code no annotation author
   * wrote. The type locator, constructor resolver list and bean resolver are already disabled, so
   * such a node could only fail at the first evaluation; rejecting the tree at resolution keeps the
   * failure at bean creation and names the construct instead of surfacing as an EL error per call.
   *
   * @param node the AST root, or {@code null}
   * @throws IllegalStateException when the tree contains a forbidden node
   */
  static void inspect(@Nullable SpelNode node) {
    if (node == null) {
      return;
    }
    if (node instanceof TypeReference || node instanceof ConstructorReference || node instanceof BeanReference) {
      throw new IllegalStateException("Forbidden SpEL AST node: " + node.getClass().getSimpleName());
    }
    for (int i = 0; i < node.getChildCount(); i++) {
      inspect(node.getChild(i));
    }
  }

  /**
   * Checks whether the root AST node represents the exact expression {@code #root.args}.
   *
   * @param root the AST root node
   * @return {@code true} if the AST is strictly {@code #root.args}
   */
  private static boolean isWholeRootArgs(SpelNode root) {
    return (
      root instanceof CompoundExpression compound &&
      compound.getChildCount() == 2 &&
      compound.getChild(0) instanceof VariableReference variable &&
      "root".equals(variableName(variable)) &&
      compound.getChild(1) instanceof PropertyOrFieldReference property &&
      "args".equals(property.getName())
    );
  }

  /**
   * Extracts the unprefixed variable name from a {@link VariableReference} AST node.
   *
   * @param reference the variable reference node
   * @return the variable name without the leading {@code '#'}
   */
  private static String variableName(VariableReference reference) {
    String ast = reference.toStringAST();
    return ast.startsWith("#") ? ast.substring(1) : ast;
  }

  /**
   * Parses the zero-based positional index of a canonical {@code pN}/{@code aN} variable name.
   *
   * @param variable the unprefixed variable name
   * @return the non-negative positional index, or {@code -1} if {@code variable} is not a valid
   *         canonical positional name (e.g., non-numeric, leading zeros, or integer overflow)
   */
  static int argumentIndex(String variable) {
    int length = variable.length();
    if (length < 2) {
      return -1;
    }
    char prefix = variable.charAt(0);
    if (prefix != 'p' && prefix != 'a') {
      return -1;
    }
    return CanonicalInt.parse(variable, 1, length);
  }

  /**
   * Compiles a guard AST whose entire form is a parameter comparison into a predicate over the
   * argument array.
   *
   * <p>Only shapes whose SpEL answer equals a direct argument test are recognized: {@code #x !=
   * null}, {@code #x == null}, a {@code boolean} parameter on its own, a boxed {@code Boolean}
   * parameter that is the whole guard, the negation of a {@code boolean} parameter, and {@code &&}
   * combinations of those. Everything else answers {@code null} and keeps the SpEL path, so a
   * recognized predicate can never change the guard's meaning.
   *
   * @param node     the guard's root AST node
   * @param method   the annotated method
   * @param bindings the method's parameter slot table
   * @param topLevel whether {@code node} is the whole guard rather than an operand of {@code &&}
   * @return the predicate, or {@code null} when the guard is not a parameter comparison
   */
  private static @Nullable DirectPredicate extractPredicate(
    SpelNode node,
    Method method,
    ParameterBindings bindings,
    boolean topLevel
  ) {
    if (node instanceof OpNE && node.getChildCount() == 2) {
      int slot = nullComparedSlot(node.getChild(0), node.getChild(1), method, bindings);
      return slot >= 0 ? args -> slot < args.length && args[slot] != null : null;
    }
    if (node instanceof OpEQ && node.getChildCount() == 2) {
      int slot = nullComparedSlot(node.getChild(0), node.getChild(1), method, bindings);
      return slot >= 0 ? args -> slot >= args.length || args[slot] == null : null;
    }
    if (node instanceof VariableReference reference) {
      int slot = booleanSlot(reference, method, bindings, topLevel);
      return slot >= 0 ? args -> slot < args.length && Boolean.TRUE.equals(args[slot]) : null;
    }
    if (
      node instanceof OperatorNot &&
      node.getChildCount() == 1 &&
      node.getChild(0) instanceof VariableReference reference
    ) {
      int slot = booleanSlot(reference, method, bindings, false);
      return slot >= 0 ? args -> slot < args.length && Boolean.FALSE.equals(args[slot]) : null;
    }
    if (node instanceof OpAnd && node.getChildCount() == 2) {
      // An operand is never the whole guard: SpEL's && fails on a null operand, so only a
      // primitive boolean may answer a direct test here.
      DirectPredicate left = extractPredicate(node.getChild(0), method, bindings, false);
      if (left == null) {
        return null;
      }
      DirectPredicate right = extractPredicate(node.getChild(1), method, bindings, false);
      return right != null ? args -> left.test(args) && right.test(args) : null;
    }
    return null;
  }

  /**
   * Returns the parameter slot one side of a {@code #x != null} comparison addresses.
   *
   * @param first    the left operand
   * @param second   the right operand
   * @param method   the annotated method
   * @param bindings the method's parameter slot table
   * @return the slot, or {@code -1} when the comparison is not a parameter null check
   */
  private static int nullComparedSlot(SpelNode first, SpelNode second, Method method, ParameterBindings bindings) {
    VariableReference reference =
      first instanceof VariableReference ref && second instanceof NullLiteral
        ? ref
        : second instanceof VariableReference ref && first instanceof NullLiteral
          ? ref
          : null;
    if (reference == null) {
      return -1;
    }
    return directSlot(reference, method, bindings);
  }

  /**
   * Returns the parameter slot a variable reference addresses when the proxy reports that argument
   * as one position.
   *
   * @param reference the variable reference
   * @param method    the annotated method
   * @param bindings  the method's parameter slot table
   * @return the slot, or {@code -1} when the variable is unbound or is the varargs tail (whose
   *         arguments the proxy reports as one array, not as the value SpEL sees)
   */
  private static int directSlot(VariableReference reference, Method method, ParameterBindings bindings) {
    int slot = bindings.slotOf(variableName(reference));
    return slot >= 0 && (!method.isVarArgs() || slot != method.getParameterCount() - 1) ? slot : -1;
  }

  /**
   * Returns the parameter slot a variable reference addresses when that parameter is a boolean.
   *
   * @param reference the variable reference
   * @param method    the annotated method
   * @param bindings  the method's parameter slot table
   * @param boxed     whether a {@code Boolean} parameter is accepted as well as a {@code boolean}
   *                  one, which only the whole guard may do: a top-level {@code null} answers
   *                  {@code false} like any other non-true guard, while a {@code null} operand of
   *                  {@code &&} must keep failing in SpEL
   * @return the slot, or {@code -1} when the variable is not a boolean parameter
   */
  private static int booleanSlot(
    VariableReference reference,
    Method method,
    ParameterBindings bindings,
    boolean boxed
  ) {
    int slot = directSlot(reference, method, bindings);
    if (slot < 0) {
      return -1;
    }
    Class<?> type = method.getParameterTypes()[slot];
    return type == boolean.class || (boxed && type == Boolean.class) ? slot : -1;
  }

  /** A guard form that answers directly from the invocation arguments. */
  @FunctionalInterface
  private interface DirectPredicate {
    /**
     * Tests one invocation's arguments.
     *
     * @param args the invocation arguments
     * @return the guard's answer
     */
    boolean test(Object[] args);
  }

  /**
   * Traverses a SpEL AST to validate variable references and record context dependency facts.
   */
  private static final class AstInspector {

    private final String text;
    private final String role;
    private final Method method;
    private final ParameterBindings bindings;
    private final boolean resultAllowed;

    private boolean referencesResult;
    private boolean referencesInvocationContext;
    private boolean referencesRoot;
    private boolean referencesRuntimeCall;

    /**
     * Creates an inspector bound to one method attribute.
     *
     * @param text          the stripped expression text
     * @param role          the attribute name used in diagnostics
     * @param method        the annotated method
     * @param bindings      the method's parameter slot table
     * @param resultAllowed whether {@code #result} is permitted in this phase
     */
    private AstInspector(String text, String role, Method method, ParameterBindings bindings, boolean resultAllowed) {
      this.text = text;
      this.role = role;
      this.method = method;
      this.bindings = bindings;
      this.resultAllowed = resultAllowed;
    }

    /**
     * Recursively inspects a SpEL AST node and its children.
     *
     * @param node       the current AST node
     * @param inElement  whether traversal is currently inside a collection selection or projection,
     *                   where {@code #this} and unqualified accesses target the current element
     * @param onReceiver whether this node is a chained member (property, method, indexer, etc.)
     *                   invoked on a preceding receiver within a {@link CompoundExpression}
     */
    private void inspect(SpelNode node, boolean inElement, boolean onReceiver) {
      if (node instanceof InlineMap) {
        // An unquoted key is a PropertyOrFieldReference the evaluator reads by name; it never
        // touches #root, so it must neither mark the map dynamic nor disqualify it from folding.
        for (int i = 0; i < node.getChildCount(); i++) {
          SpelNode child = node.getChild(i);
          if ((i & 1) == 0 && child instanceof PropertyOrFieldReference) {
            continue;
          }
          inspect(child, inElement, false);
        }
        return;
      }
      if (node instanceof FunctionReference) {
        throw new IllegalStateException(
          role + " '" + text + "' on " + method + " cannot call a SpEL function: no functions are registered"
        );
      }
      if (node instanceof Assign || node instanceof OpInc || node instanceof OpDec) {
        // Every context this layer evaluates with reports isAssignmentEnabled() == false, so these
        // nodes could only fail at the first evaluation.
        throw new IllegalStateException(
          role + " '" + text + "' on " + method + " cannot mutate state: cache expressions are read-only"
        );
      }
      if (node instanceof VariableReference reference) {
        inspectVariable(reference, inElement);
      } else if (node instanceof BeanReference) {
        referencesInvocationContext = true;
      } else if (isRuntimeCall(node)) {
        referencesRuntimeCall = true;
        if (!inElement && !onReceiver && appliesToRoot(node)) {
          referencesInvocationContext = true;
          referencesRoot = true;
        }
      } else if (!inElement && !onReceiver && appliesToRoot(node)) {
        // An unqualified property/method/indexer/selection/projection targets #root.
        referencesInvocationContext = true;
        referencesRoot = true;
      }

      boolean compound = node instanceof CompoundExpression;
      boolean childInElement = inElement || node instanceof Selection || node instanceof Projection;
      for (int i = 0; i < node.getChildCount(); i++) {
        inspect(node.getChild(i), childInElement, compound && i > 0);
      }
    }

    /**
     * Validates a variable reference and updates dependency flags.
     *
     * @param reference the variable reference AST node
     * @param inElement whether the reference occurs inside a selection or projection
     */
    @SuppressWarnings("all")
    private void inspectVariable(VariableReference reference, boolean inElement) {
      String variable = variableName(reference);
      if ("result".equals(variable)) {
        if (!resultAllowed) {
          throw new IllegalStateException(
            role + " '" + text + "' on " + method + " cannot use #result: this phase does not bind a method result"
          );
        }
        referencesResult = true;
      } else if ("this".equals(variable) && inElement) {
        // Inside a selection or projection, #this denotes the current element rather than #root.
      } else if ("root".equals(variable) || "this".equals(variable)) {
        referencesInvocationContext = true;
        referencesRoot = true;
      } else {
        referencesInvocationContext = true;
        if (bindings.slotOf(variable) < 0) {
          throw unknownVariable(variable);
        }
      }
    }

    /**
     * Builds a diagnostic exception explaining why an unknown variable cannot be resolved.
     *
     * @param variable the unresolved variable name
     * @return an {@link IllegalStateException} with actionable guidance
     */
    private IllegalStateException unknownVariable(String variable) {
      int index = argumentIndex(variable);
      if (index >= bindings.parameterCount()) {
        return new IllegalStateException(
          role +
            " '" +
            text +
            "' on " +
            method +
            " addresses parameter " +
            index +
            ", but the method declares " +
            bindings.parameterCount()
        );
      }
      if (bindings.parameterCount() > 0 && !bindings.hasParameterNames()) {
        return new IllegalStateException(
          role +
            " '" +
            text +
            "' on " +
            method +
            " references parameter '#" +
            variable +
            "', but parameter names are not available; compile with -parameters or use #p0/#a0"
        );
      }
      return new IllegalStateException(
        role + " '" + text + "' on " + method + " references unknown variable '#" + variable + "'"
      );
    }

    /**
     * Returns whether the given AST node can only be evaluated at runtime, even when its children
     * are literals: it reads a type, a constructor, a member, a function, or a collection element of
     * a receiver rather than this expression's own operands.
     *
     * @param node the AST node to test
     * @return {@code true} if the node disqualifies the expression from constant folding
     */
    private static boolean isRuntimeCall(SpelNode node) {
      return (
        node instanceof TypeReference ||
        node instanceof ConstructorReference ||
        node instanceof MethodReference ||
        node instanceof PropertyOrFieldReference ||
        node instanceof Selection ||
        node instanceof Projection
      );
    }

    /**
     * Returns whether the given AST node implicitly evaluates against {@code #root} when not
     * attached to an explicit receiver or element scope.
     *
     * @param node the AST node to test
     * @return {@code true} if the node accesses members or elements of the current target
     */
    private static boolean appliesToRoot(SpelNode node) {
      return (
        node instanceof PropertyOrFieldReference ||
        node instanceof MethodReference ||
        node instanceof Indexer ||
        node instanceof Selection ||
        node instanceof Projection
      );
    }
  }
}
