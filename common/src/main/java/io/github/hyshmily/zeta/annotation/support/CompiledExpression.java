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

import io.github.hyshmily.zeta.policy.ScalarCodec;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;
import org.springframework.core.convert.TypeDescriptor;
import org.springframework.expression.EvaluationContext;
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
 * Type, constructor and bean references are ordinary SpEL and are evaluated at runtime against the
 * context's type locator and bean resolver. Runtime failures propagate to the caller instead of
 * being swallowed into default answers.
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

  private static final int PURE_CONSTANT = 1;
  private static final int REFERENCES_ROOT = 1 << 1;
  private static final int REFERENCES_BEAN = 1 << 2;
  private static final int REFERENCES_RESULT = 1 << 3;
  private static final int REFERENCES_INVOCATION_CONTEXT = 1 << 4;

  private static final TypeDescriptor BOOLEAN_TYPE = TypeDescriptor.valueOf(Boolean.class);

  /** The shared absent expression marker. */
  public static final CompiledExpression ABSENT = new CompiledExpression(0, null, null, null, null);

  private final byte flags;
  private final @Nullable String raw;
  private final @Nullable SpelExpression expression;

  /** The read-only context of the owning resolver, used when a phase passes none. */
  private final @Nullable EvaluationContext emptyContext;

  /**
   * The argument-only form of this guard when the whole AST is a parameter comparison, or {@code
   * null} when the guard must be evaluated by SpEL.
   */
  private final @Nullable DirectPredicate directPredicate;

  /** Creates a compiled expression instance with precomputed static analysis facts. */
  private CompiledExpression(
    int flags,
    @Nullable String raw,
    @Nullable SpelExpression expression,
    @Nullable EvaluationContext emptyContext,
    @Nullable DirectPredicate directPredicate
  ) {
    this.flags = (byte) flags;
    this.raw = raw;
    this.expression = expression;
    this.emptyContext = emptyContext;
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
    boolean resultAllowed,
    boolean guard
  ) {
    String text = raw == null ? null : raw.strip();
    if (text == null || text.isEmpty()) {
      return ABSENT;
    }

    SpelExpression expression = parse(text, role, method, parser);
    SpelNode root = expression.getAST();
    AstInspector inspector = new AstInspector(text, role, method, resultAllowed, bindings);
    inspector.inspect(root, false, false);
    inspector.validate();
    int flags = inspector.flags();
    DirectPredicate predicate =
      !guard || (flags & (REFERENCES_RESULT | REFERENCES_ROOT)) != 0
        ? null
        : extractPredicate(root, method, true, bindings);
    return new CompiledExpression(flags, text, expression, emptyContext, predicate);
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
   * Returns whether this expression is present and evaluates from literals and operators alone.
   *
   * <p>A pure constant reads no variable, bean, type, constructor, function, property, method or
   * collection element of the invocation, so resolution can evaluate it once and store the result.
   *
   * @return {@code true} if the expression can be evaluated at resolution time
   */
  public boolean isPureConstant() {
    return (flags & PURE_CONSTANT) != 0;
  }

  /**
   * Returns whether evaluating this expression requires a per-invocation {@link EvaluationContext}.
   *
   * @return {@code true} if the expression is present and depends on {@code #result} or invocation
   *         state
   */
  public boolean needsContext() {
    return (flags & (REFERENCES_RESULT | REFERENCES_INVOCATION_CONTEXT)) != 0;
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
   * Returns whether this expression references a Spring bean ({@code @beanName}).
   *
   * @return {@code true} if a {@link BeanReference} appears in the AST
   */
  public boolean referencesBean() {
    return (flags & REFERENCES_BEAN) != 0;
  }

  /**
   * Returns whether this expression references {@code #result}.
   *
   * @return {@code true} if {@code #result} appears in the AST
   */
  public boolean referencesResult() {
    return (flags & REFERENCES_RESULT) != 0;
  }

  /**
   * Returns whether this expression depends on invocation state other than {@code #result}, such as
   * a parameter variable, {@code #root}/{@code #this}, an implicit root property/method/indexer
   * access.
   *
   * @return {@code true} if non-result invocation context is referenced
   */
  public boolean referencesInvocationContext() {
    return (flags & REFERENCES_INVOCATION_CONTEXT) != 0;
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
    return (flags & REFERENCES_ROOT) != 0;
  }

  /**
   * Resolves the zero-based parameter slot that may be read directly without SpEL evaluation,
   * excluding a varargs tail parameter which must go through SpEL so the expanded array is preserved.
   *
   * @param method   the annotated method
   * @param bindings the method's parameter slot table
   * @return the zero-based parameter slot, or {@code -1}
   */
  public int directArgumentSlot(Method method, ParameterBindings bindings) {
    // A reserved name resolves to the bound root or result, never to a parameter of the same name,
    // so it must never take the direct-slot path: that path reads the argument before the body runs.
    SpelExpression spel = this.expression;
    if (spel == null || referencesResult() || referencesRoot()) {
      return -1;
    }
    return spel.getAST() instanceof VariableReference ref ? nonVarargsSlot(method, bindings, variableName(ref)) : -1;
  }

  private static final int CONCAT_INVALID = 0;
  private static final int CONCAT_NON_STRING = 1;
  private static final int CONCAT_STRING = 2;

  /**
   * Compiled string-concatenation chain ({@code literals[0] + arg[slots[0]] + literals[1] + ...})
   * evaluated without SpEL context allocation.
   *
   * @param literals       {@code slots.length + 1} literal segments
   * @param slots          non-varargs parameter slot indices
   * @param canBeContainer whether each slot's declared type can hold a container at runtime
   */
  public record ConcatTemplate(String[] literals, int[] slots, boolean[] canBeContainer) {}

  /**
   * Walks the leftmost {@link OpPlus} spine and returns its proven non-blank leading
   * {@link StringLiteral}, or {@code null} when no static string prefix is guaranteed.
   */
  public @Nullable String leadingStringLiteral() {
    SpelExpression spel = this.expression;
    if (spel == null) {
      return null;
    }
    SpelNode node = spel.getAST();
    while (node instanceof OpPlus && node.getChildCount() == 2) {
      node = node.getChild(0);
    }
    if (node instanceof StringLiteral literal && literal.getLiteralValue().getValue() instanceof String text) {
      return text.isBlank() ? null : text;
    }
    return null;
  }

  /**
   * Recognizes a SpEL {@code +} concatenation chain whose every operand is a {@link StringLiteral}
   * or non-varargs parameter reference, with at least one proven {@link String} operand on every
   * {@code OpPlus} node and no {@code #result} or {@code #root} references.
   */
  public @Nullable ConcatTemplate concatTemplate(Method method, ParameterBindings bindings) {
    SpelExpression spel = this.expression;
    if (spel == null || referencesResult() || referencesRoot()) {
      return null;
    }
    SpelNode root = spel.getAST();
    if (!(root instanceof OpPlus) || checkConcat(root, method, bindings) != CONCAT_STRING) {
      return null;
    }
    List<String> literals = new ArrayList<>(4);
    List<Integer> slots = new ArrayList<>(3);
    StringBuilder pending = new StringBuilder();
    flattenConcat(root, method, bindings, literals, slots, pending);
    literals.add(pending.toString());
    int slotCount = slots.size();
    int[] slotArray = new int[slotCount];
    boolean[] containerChecks = new boolean[slotCount];
    Class<?>[] paramTypes = method.getParameterTypes();
    for (int i = 0; i < slotCount; i++) {
      int slot = slots.get(i);
      slotArray[i] = slot;
      containerChecks[i] = ScalarCodec.canBeContainer(paramTypes[slot]);
    }
    return new ConcatTemplate(literals.toArray(String[]::new), slotArray, containerChecks);
  }

  private static int checkConcat(SpelNode node, Method method, ParameterBindings bindings) {
    if (node instanceof StringLiteral literal) {
      return literal.getLiteralValue().getValue() instanceof String ? CONCAT_STRING : CONCAT_INVALID;
    }
    if (node instanceof VariableReference ref) {
      int slot = nonVarargsSlot(method, bindings, variableName(ref));
      if (slot < 0) {
        return CONCAT_INVALID;
      }
      return method.getParameterTypes()[slot] == String.class ? CONCAT_STRING : CONCAT_NON_STRING;
    }
    if (node instanceof OpPlus && node.getChildCount() == 2) {
      int left = checkConcat(node.getChild(0), method, bindings);
      if (left == CONCAT_INVALID) {
        return CONCAT_INVALID;
      }
      int right = checkConcat(node.getChild(1), method, bindings);
      if (right == CONCAT_INVALID || (left != CONCAT_STRING && right != CONCAT_STRING)) {
        return CONCAT_INVALID;
      }
      return CONCAT_STRING;
    }
    return CONCAT_INVALID;
  }

  private static void flattenConcat(
    SpelNode node,
    Method method,
    ParameterBindings bindings,
    List<String> literals,
    List<Integer> slots,
    StringBuilder pending
  ) {
    if (node instanceof StringLiteral literal) {
      pending.append((String) Objects.requireNonNull(literal.getLiteralValue().getValue()));
      return;
    }
    if (node instanceof VariableReference ref) {
      literals.add(pending.toString());
      pending.setLength(0);
      slots.add(nonVarargsSlot(method, bindings, variableName(ref)));
      return;
    }
    flattenConcat(node.getChild(0), method, bindings, literals, slots, pending);
    flattenConcat(node.getChild(1), method, bindings, literals, slots, pending);
  }

  /**
   * Evaluates this expression against the given context.
   *
   * @param context the phase context, or {@code null} when the expression reads no invocation state
   * @return the evaluated value, or {@code null} if absent or the expression evaluates to {@code null}
   */
  public @Nullable Object getValue(@Nullable EvaluationContext context) {
    SpelExpression expr = this.expression;
    return expr == null ? null : expr.getValue(resolveContext(context));
  }

  /**
   * Evaluates an admission guard: an absent guard admits, while a {@code null} or non-true answer
   * denies admission.
   *
   * @param context the phase context, or {@code null} when the guard reads no invocation state
   * @return {@code true} if the guarded operation may proceed
   */
  public boolean evalAdmission(@Nullable EvaluationContext context) {
    SpelExpression expr = this.expression;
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
  public boolean evalAdmission(@Nullable Object[] args, @Nullable EvaluationContext context) {
    DirectPredicate predicate = this.directPredicate;
    return predicate != null ? predicate.test(args) : evalAdmission(context);
  }

  /**
   * Evaluates a veto guard: an absent guard does not veto, and a {@code null} or non-true answer
   * does not veto either.
   *
   * @param context the phase context, or {@code null} when the guard reads no invocation state
   * @return {@code true} if the guard vetoes the operation
   */
  public boolean evalVeto(@Nullable EvaluationContext context) {
    SpelExpression expr = this.expression;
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
  public boolean evalVeto(@Nullable Object[] args, @Nullable EvaluationContext context) {
    DirectPredicate predicate = this.directPredicate;
    return predicate != null ? predicate.test(args) : evalVeto(context);
  }

  /**
   * Evaluates a non-null expression as a boolean condition.
   */
  private boolean evaluatesTrue(SpelExpression expression, @Nullable EvaluationContext context) {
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

  private EvaluationContext resolveContext(@Nullable EvaluationContext context) {
    return context != null
      ? context
      : Objects.requireNonNull(emptyContext, "no evaluation context is available for this expression");
  }

  /**
   * Parses raw SpEL text and wraps parser failures in a descriptive {@link IllegalStateException}.
   */
  private static SpelExpression parse(String text, String role, Method method, SpelExpressionParser parser) {
    try {
      return parser.parseRaw(text);
    } catch (RuntimeException e) {
      throw new IllegalStateException(role + " '" + text + "' cannot be parsed for " + method, e);
    }
  }

  /**
   * Extracts the unprefixed variable name from a {@link VariableReference} AST node.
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
  public static int argumentIndex(String variable) {
    int length = variable.length();
    if (length < 2) {
      return -1;
    }
    char prefix = variable.charAt(0);
    if (prefix != 'p' && prefix != 'a') {
      return -1;
    }
    int digits = length - 1;
    if (digits > 10 || (digits > 1 && variable.charAt(1) == '0')) {
      return -1;
    }
    long value = 0L;
    for (int i = 1; i < length; i++) {
      int digit = variable.charAt(i) - '0';
      if (digit < 0 || digit > 9) {
        return -1;
      }
      value = value * 10L + digit;
    }
    return value <= Integer.MAX_VALUE ? (int) value : -1;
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
   */
  private static @Nullable DirectPredicate extractPredicate(
    SpelNode node,
    Method method,
    boolean topLevel,
    ParameterBindings bindings
  ) {
    if (node instanceof OpNE && node.getChildCount() == 2) {
      int slot = nullComparedSlot(method, node.getChild(0), node.getChild(1), bindings);
      return slot >= 0 ? args -> slot < args.length && args[slot] != null : null;
    }
    if (node instanceof OpEQ && node.getChildCount() == 2) {
      int slot = nullComparedSlot(method, node.getChild(0), node.getChild(1), bindings);
      return slot >= 0 ? args -> slot >= args.length || args[slot] == null : null;
    }
    if (node instanceof VariableReference reference) {
      int slot = booleanSlot(method, topLevel, bindings, reference);
      return slot >= 0 ? args -> slot < args.length && Boolean.TRUE.equals(args[slot]) : null;
    }
    if (
      node instanceof OperatorNot &&
      node.getChildCount() == 1 &&
      node.getChild(0) instanceof VariableReference reference
    ) {
      int slot = booleanSlot(method, false, bindings, reference);
      return slot >= 0 ? args -> slot < args.length && Boolean.FALSE.equals(args[slot]) : null;
    }
    if (node instanceof OpAnd && node.getChildCount() == 2) {
      // An operand is never the whole guard: SpEL's && fails on a null operand, so only a
      // primitive boolean may answer a direct test here.
      DirectPredicate left = extractPredicate(node.getChild(0), method, false, bindings);
      if (left == null) {
        return null;
      }
      DirectPredicate right = extractPredicate(node.getChild(1), method, false, bindings);
      return right != null ? args -> left.test(args) && right.test(args) : null;
    }
    return null;
  }

  private static int nullComparedSlot(Method method, SpelNode first, SpelNode second, ParameterBindings bindings) {
    VariableReference reference =
      first instanceof VariableReference ref && second instanceof NullLiteral
        ? ref
        : second instanceof VariableReference ref && first instanceof NullLiteral
          ? ref
          : null;
    if (reference == null) {
      return -1;
    }
    return nonVarargsSlot(method, bindings, variableName(reference));
  }

  /**
   * Returns the parameter slot a variable name addresses when it is not a varargs tail. Varargs
   * tail parameters return {@code -1} so the expanded array flows through SpEL instead of being
   * read directly.
   */
  private static int nonVarargsSlot(Method method, ParameterBindings bindings, String variable) {
    int slot = bindings.slotOf(variable);
    return slot >= 0 && (!method.isVarArgs() || slot != method.getParameterCount() - 1) ? slot : -1;
  }

  /**
   * Returns the parameter slot a variable reference addresses when that parameter is a boolean.
   * When {@code boxed} is {@code true}, {@link Boolean} parameters are accepted in addition to
   * primitive {@code boolean}, because only a top-level guard coerces {@code null} to {@code false}
   * while an operand of {@code &&} must fail in SpEL.
   */
  private static int booleanSlot(
    Method method,
    boolean boxed,
    ParameterBindings bindings,
    VariableReference reference
  ) {
    int slot = nonVarargsSlot(method, bindings, variableName(reference));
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
    boolean test(@Nullable Object[] args);
  }

  /**
   * One depth-first pass over a SpEL AST that validates it and records the context dependency
   * facts. Errors are recorded and thrown by {@link #validate()} afterwards, so a forbidden
   * construct anywhere in the tree outranks a variable diagnostic, exactly as a separate security
   * walk would report it.
   */
  private static final class AstInspector {

    private final String text;
    private final String role;
    private final Method method;
    private final boolean resultAllowed;
    private final ParameterBindings bindings;

    private boolean referencesRoot;
    private boolean referencesBean;
    private boolean referencesResult;
    private boolean referencesRuntimeCall;
    private boolean referencesInvocationContext;

    private @Nullable String unresolvedVariable;
    private @Nullable IllegalStateException malformed;

    private AstInspector(String text, String role, Method method, boolean resultAllowed, ParameterBindings bindings) {
      this.text = text;
      this.role = role;
      this.method = method;
      this.resultAllowed = resultAllowed;
      this.bindings = bindings;
    }

    /**
     * Throws the first recorded failure, in the order the layer reports them: a malformed construct,
     * then an unknown variable.
     */
    private void validate() {
      if (malformed != null) {
        throw malformed;
      }
      if (unresolvedVariable != null) {
        throw unknownVariable(unresolvedVariable);
      }
    }

    private int flags() {
      int mask = 0;
      if (!referencesResult && !referencesInvocationContext && !referencesRuntimeCall) {
        mask |= PURE_CONSTANT;
      }
      if (referencesRoot) {
        mask |= REFERENCES_ROOT;
      }
      if (referencesBean) {
        mask |= REFERENCES_BEAN;
      }
      if (referencesResult) {
        mask |= REFERENCES_RESULT;
      }
      if (referencesInvocationContext) {
        mask |= REFERENCES_INVOCATION_CONTEXT;
      }
      return mask;
    }

    /**
     * Recursively inspects one AST node and its children. {@code inElement} tracks selection or
     * projection scopes where {@code #this} and unqualified accesses target the current element;
     * {@code onReceiver} marks non-first children within a {@link CompoundExpression}.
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
        recordMalformed(" cannot call a SpEL function: no functions are registered");
      } else if (node instanceof Assign || node instanceof OpInc || node instanceof OpDec) {
        // Every context this layer evaluates with reports isAssignmentEnabled() == false.
        recordMalformed(" cannot mutate state: cache expressions are read-only");
      } else if (node instanceof VariableReference reference) {
        inspectVariable(reference, inElement);
      } else if (node instanceof BeanReference) {
        // A bean reference resolves through the context's bean resolver, which every evaluation
        // context of this layer carries regardless of the invocation: `@bean` needs no method
        // arguments, no target and no result snapshot. Keeping it out of invocation-context
        // dependencies allows `@validator.ok(#result)` on a self-warming method and avoids
        // allocating a per-call context on L1 hits.
        referencesBean = true;
        referencesRuntimeCall = true;
      } else {
        if (isRuntimeCall(node)) {
          referencesRuntimeCall = true;
        }
        if (!inElement && !onReceiver && appliesToRoot(node)) {
          // An unqualified property/method/indexer/selection/projection targets #root.
          referencesInvocationContext = true;
          referencesRoot = true;
        }
      }

      boolean compound = node instanceof CompoundExpression;
      boolean childInElement = inElement || node instanceof Selection || node instanceof Projection;
      for (int i = 0; i < node.getChildCount(); i++) {
        inspect(node.getChild(i), childInElement, compound && i > 0);
      }
    }

    /**
     * Validates a variable reference and updates dependency flags.
     */
    private void inspectVariable(VariableReference reference, boolean inElement) {
      String variable = variableName(reference);
      if ("result".equals(variable)) {
        if (!resultAllowed) {
          recordMalformed(" cannot use #result: this phase does not bind a method result");
          return;
        }
        referencesResult = true;
        return;
      }
      if ("this".equals(variable) && inElement) {
        // Inside a selection or projection, #this denotes the current element rather than #root.
        return;
      }
      if ("root".equals(variable) || "this".equals(variable)) {
        referencesInvocationContext = true;
        referencesRoot = true;
      } else {
        referencesInvocationContext = true;
        if (bindings.slotOf(variable) < 0 && unresolvedVariable == null) {
          unresolvedVariable = variable;
        }
      }
    }

    private void recordMalformed(String detail) {
      if (malformed == null) {
        malformed = new IllegalStateException(role + " '" + text + "' on " + method + detail);
      }
    }

    /**
     * Builds a diagnostic exception explaining why an unknown variable cannot be resolved.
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
