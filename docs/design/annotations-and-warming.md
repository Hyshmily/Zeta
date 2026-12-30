# Annotations, SpEL Evaluation & Warming

[← Design Decisions Index](../design-decisions.md)

Spring AOP cache annotations (`@ZetaCached`, `@ZetaPut` / `@ZetaPuts`, `@ZetaInvalidate`), SpEL evaluation, key-policy resolution, and background warming (`common/annotation`, `common/policy`, `common/scheduler`).

## Contents

- [Annotations](#annotations)
  - [Verb model and refresh bypass](#verb-model-and-refresh-bypass)
  - [Key stringification and SpEL guards](#key-stringification-and-spel-guards)
  - [Method and plan resolution](#method-and-plan-resolution)
  - [Argument snapshots, AOP order and evaluation context](#argument-snapshots-aop-order-and-evaluation-context)
- [Annotation reads](#annotation-reads)
- [Annotation attributes](#annotation-attributes)
- [Key policy resolution and background warming](#key-policy-resolution-and-background-warming)

## Annotations

**`WarmTrigger.INHERIT` vs `OFF` on `@ZetaCached`.** Using a boolean or overloading `OFF` as both
"not specified" and "explicitly disable" prevented an annotation from vetoing a pattern or global
warming policy. `WarmTrigger` (`INHERIT`, `OFF`, `LOCAL`, `CLUSTER`, `ANY`) separates leaving
ownership to `ZetaKeyPolicyConfigurer` / `zeta.warm.overrides` / global defaults (`INHERIT`, the
default) from explicitly disabling warming (`OFF`). Non-`INHERIT` triggers require an explicit
`pattern` (SpEL `pattern` auto-derivation was removed when `@ZetaCached` unified around templates).
Failure prevented: a method-level `OFF` silently being ignored when global or prefix warming is
enabled. Owner: `ZetaCached`, `WarmTrigger`, `AnnotatedWarmLoader`.

### Verb model and refresh bypass

**Three verbs, one annotation each; no Spring Cache abstraction.** `@ZetaCached`, `@ZetaPut` and
`@ZetaInvalidate` are the declarative form of `get`, `put` and `invalidate`. They replaced a
Spring Cache adapter — a `CacheManager`/`Cache` pair plus one advice implementing both Spring's
operation model and six companion annotations (`@CacheTtl`, `@Intercept`, `@Fallback`, `@Preload`,
`@Tag`, `@SkipSync`) when narrowing the project's scope to the three cache verbs. The
companion layer was not one feature but a second product: rate limiting and concurrency isolation
(`@Intercept` with Bucket4j), exception-to-value degradation (`@Fallback`), a "preload" that
inflated sketch counts instead of warming values (`@Preload`), and a tagging sugar equal to one
facade call (`@Tag`). Each either duplicated a facade/caller capability or contradicted a stated
invariant: local interception made the local TopK an authority in the steady state, and its
`peek`-based path could serve a soft-expired value indefinitely because no loader was involved.
The adapter also could not be made correct on its own terms — the key was resolved twice in two
SpEL dialects, a plain `@Cacheable` had no loader (so a soft-expired hit could not arm a refresh),
and `@Caching`'s advice nesting could shadow a write with the read's marker.

**The method body is the loader.** A read passes the invocation as the engine's loader, so a
soft-expired entry serves stale while one background refresh runs, concurrent same-key misses
merge through SingleFlight, and the pre-read stamp is sampled by the engine inside the load.
`null` is never stored. Unchecked failures (`Error` and `RuntimeException`) propagate directly
through the engine (filtered by the circuit breaker's `excludeExceptions` / `includeExceptions`
rules). Checked exceptions from the foreground `load()` are wrapped in a stackless
`CheckedBodyFailure` so they cross `CacheLoader`'s unchecked boundary and are unwrapped and
rethrown intact by `ZetaCacheInterceptor.read`; if a foreground `unless` evaluation throws inside
`isCacheable`, the loader records it in `foregroundUnlessFailure` and rethrows after `get` returns.
On the refresh leg (`reload()`), checked exceptions are wrapped in `IllegalStateException` so the
engine's refresh failure path (WARN plus a closed retry window) observes a real failure. Owner:
`ZetaCacheInterceptor.read`, `ReadLoader`, `CheckedBodyFailure`.

**The refresh bypass is keyed by the target instance and resolved plan, not by a method signature.**
A reflective refresh that can only invoke a proxy records a `RefreshBypass` for the refreshing
thread so the inner advice call reaches the body instead of serving the entry being replaced. The
old marker stored the target and two `Method` views and compared them with `BridgeMethodResolver`
plus an exact parameter-type array. An interface never generates a bridge, and a multi-level
generic hierarchy (`Base<T> → Mid<N extends Number> → Leaf(Long)`) can make the proxy's reported
view and the plan's most-specific view unrelated under that comparison; the bypass then missed, the
refresh re-entered the advice and served the stale value. Every view of one method group already
shares one `CachePlan` reference in the plan table, so the marker stores `(proxy, plan)` and
normally answers with one identity comparison; a plan from a second table — a warm spec scanned for
the interface while the call resolved the implementation table — compares both `specific` methods
through `PlanResolver.sameMethod`, which resolves each against the proxy's ultimate target class.
Target matching resolves `ProxySupport.deepestSingletonTarget(proxy)` once when the token is armed
and requires reference equality whenever both sides resolve a singleton target, falling back to
`AopProxyUtils.ultimateTargetClass` only for a dynamic target source (such as `RefreshScope`).
Matching on `ultimateTargetClass` alone made every Spring Data repository proxy (all backed by
`SimpleJpaRepository`) and every same-class bean match another bean's token, so an outer advice
calling a sibling repository consumed the bypass meant for the original call. Owner:
`ZetaCacheInterceptor.invoke`, `RefreshBypass`, `ProxySupport.deepestSingletonTarget`,
`PlanResolver.sameMethod`.

**The bypass marker is a per-thread map entry, not a thread-local.** Every cached read has to ask
"is this call the refresh I am running?", and a `ThreadLocal` answers that question by writing to
the asking thread: `get()` installs a null-valued `ThreadLocalMap` entry on every request thread
that reads while a refresh is in flight anywhere in the JVM, and `remove()` then deletes it, so one
background refresh charged unrelated request threads a map insert, an array probe and — once the
table filled — an `expungeStaleEntry` sweep on the read path. The marker now lives in a
`ConcurrentHashMap<Thread, RefreshBypass>` keyed by the calling thread, which reads nothing into
the caller's own state, and the process-wide in-flight counter keeps the lookup off the steady
state entirely: with no refresh running, a hit never touches the map. The marker is still one-shot
(consumed by the advice call it describes) and still restores the previous marker, so a nested
refresh of another method does not drop the outer bypass. Owner: `ZetaCacheInterceptor.BYPASSES`,
`ZetaCacheInterceptor.invokeBypassingCache`, `ZetaCacheInterceptor.consumeBypass`.

### Key stringification and SpEL guards

**A key is the caller's text: `String` verbatim, any other non-null scalar by `String.valueOf`.**
`CachePlan.stringifyKey` is the only conversion in the annotation layer. A `String` is the key as
written (blank fails the call), and every other scalar — `Long`, `Integer`, `UUID`, an enum, a
`BigDecimal` — is rendered by `String.valueOf`, so `key = "#id"` on `42L` addresses `"42"` and
nothing else. That means `Long 42` and `Integer 42` are one entry, which is the accepted price of a
flat key space: there is nowhere to carry a type tag, and the caller can read in the log exactly
what was stored. A caller that must keep two types apart writes the distinction into the expression
(`"'long:' + #id"`).

**A container is refused, because its text would be an identity hash.** An array, a `Collection`
or a `Map` stringifies to `[I@1a2b3c` — the identity hash of one instance on one JVM — so the same
logical argument missed on every call and after every restart, and no invalidation could name the
entry. `stringifyKey` throws at the call and names the method, which puts the failure in front of
the caller instead of leaving an entry nothing can reach. A batch removal via `@ZetaInvalidate(keys = ...)`
expands its array or `Iterable` one element at a time through the same rule, so a per-id removal addresses
exactly what a per-id read wrote.

The shipped shape encoded arguments as typed, self-delimiting parts (`[s5:alice]`, `aI[I:1]`,
`m[...]` with sorted entries) and carried a decoder (`KeyEncoding.ScalarType`) that accepted only
the canonical text its own encoder wrote. That machinery existed to make the body invertible — a
`selfWarmLoader` had to turn a physical key back into arguments — and to keep `Map` iteration order
and `Set` hash salt out of the key. With no decoder there is nothing to invert, so there is nothing
to canonicalise; and an encoding could never have covered a caller who writes the key as SpEL.
Owner: `CachePlan.stringifyKey`, `CachePlan.Key`.

**A guard that only compares parameters compiles to a predicate.** `#id != null` is the most common
`condition`/`unless` in practice, and it was evaluated by the SpEL interpreter on every call: the
read built a `Root`, a `ZetaEvaluationContext` and a `TypedValue` for an expression whose whole
answer is `args[0] != null`, then walked the AST, resolved the variable through the slot table,
boxed the operand and coerced the result to `Boolean`. `CompiledExpression` now recognizes the
whole-AST shapes whose SpEL answer equals a direct argument test — `#x != null`, `#x == null`, a
primitive `boolean` parameter alone, a boxed `Boolean` parameter only as the whole top-level guard
(as an operand of `&&` it stays on the interpreter because SpEL fails on a `null` operand instead of
answering `false`), `!#x` on a primitive `boolean`, and `&&` chains of those — and answers them from
the argument slot. `needsGuardContext()` reports whether the SpEL path is still needed, so a read
whose key is a plain or prefixed scalar argument builds no context at all. Any other guard keeps the
interpreter, so a recognized predicate can never change a guard's meaning. Owner:
`CompiledExpression.extractPredicate`, `CompiledExpression.needsGuardContext`.

**Post-body expressions read the arguments the caller passed.** A write resolved a result-independent
key before the body but evaluated `unless`, a result-dependent key and the write-time TTLs against
the live argument array after it returned, and an invalidation did the same for an after-the-body
removal. A body that sorts or zeroes an array parameter in place — the ordinary shape for a batch
API — therefore changed the answer: the guard saw values the caller never passed, so an entry was
stored although the caller's own condition vetoed it, and a key resolved after the body could
address an element the body had already replaced. `CachePlan.Write` and `CachePlan.Invalidate` now
carry `snapshotBeforeBody`, computed at resolution from the phases that actually read an argument,
and the interceptor copies the array before `proceed()` — the same rule the read path already
applied for a retained refresh loader. A method whose after-body work reads no argument pays no
copy. Owner: `CachePlan.Write`, `CachePlan.Invalidate.of`, `ZetaCacheInterceptor.write`,
`ZetaCacheInterceptor.invalidate`.

### Method and plan resolution

**The class-level default layer was removed with the namespace.** `@ZetaConfig` supplied a
`cache` name, the two TTLs, the warming triggers and the key format, and its merge rules were the
most intricate part of the resolver: sibling interfaces competed attribute by attribute, a method
attribute masked the disagreement, a class-named `cache` shadowed the interface's own, and the mask
had to be derived from whichever verb won. All four attributes are gone — a class cannot name a
prefix, a trigger or a format it does not own — so there is no second declaration layer left to
arbitrate: a method declares what only a method can answer, and a pattern declares the rest (see
[Key policy resolution and background warming](#key-policy-resolution-and-background-warming)). What remains is the rule the mask existed to hide,
kept for the verbs: two unrelated maximal declarations that disagree fail startup naming both, never
whichever the scan reached first. Owner: `PlanResolver.resolveVerb`, `PlanResolver.chooseWinner`.

**One class is scanned once.** Two callers that missed the plan table at the same time both walked
the interface graph, compiled every annotated method's SpEL, merged the same warm specs and staged
the same key-format declarations; `putIfAbsent` published one table and dropped the other scan's
work, but both scans had already paid for it, and the loser's warm-spec merge ran against a
registry the winner had just changed. A transient per-class lock now serializes the first scan and
is removed as soon as the table is published, so the lock lives as long as the scan, not as long as
the class. Owner: `PlanResolver.lookupOrScanPlanTable`, `PlanResolver.scanUnderLock`.

**A failed scan publishes neither a plan table nor partial warm specs.** `buildPlansForGroups`
collects every resolved method plan into a local map and every validated `@ZetaCached(pattern)`
spec into a local `List<WarmSpec>`, and `scanRoots` publishes them only after every group of that
class has resolved: a later method's condition, key, TTL or warm-pattern failure used to leave an
earlier method's plans or warm specs visible to a concurrent lookup, and nothing rolled them back.
`publishWarmSpecs` records a `WarmRollback` list so a duplicate-pattern collision on a later method
reverts every spec this scan just published before throwing. Owner: `PlanResolver.scanRoots`,
`PlanResolver.buildPlansForGroups`, `PlanResolver.publishWarmSpecs`.

**A `@ZetaInvalidate(keys = ...)` single argument avoids the SpEL context.** A `keys = "#ids"`
invalidation used to build `ZetaEvaluationContext`, its root and a `TypedValue` on every call just to
read one argument. `Invalidate.Operation` records the argument slot when the expression is a whole
variable (and not a varargs tail), so resolution reads `args[index]` directly; only an expression
with a receiver or `#result` still needs a context. Expansion also returns a one-element
`List.of(...)` without allocating a `LinkedHashSet`. Separating `keys` from `(key, eachKey)`
eliminates forgotten `eachKey = true` mistakes (where `key = "#ids"` failed or required static
container heuristics) and maps the three mutually exclusive targets (`key`, `keys`, `clearPrefix`) 1:1 to
`invalidate`, `invalidateAll`, and `clearPrefix`. Owner: `CachePlan.Invalidate.Operation`,
`CachePlan.Key`, `CachePlan.stringifyKey`.

**The plan's hot-path carriers are monomorphic.** `Key`, `Ttl`, `CompiledExpression` and an
invalidation `Operation` are final classes, not sealed hierarchies of one-field records. An L1 hit
calls `key.resolve`, a dynamic TTL calls `evaluate`, and a guard calls `evalAdmission` or
`evalVeto`; with four
implementations each, C2 passed its polymorphic-inline threshold and the calls stayed megamorphic.
One final class per carrier keeps the call site monomorphic, removes the empty `Absent`/constant
record shapes, and makes the `Read` flag word unnecessary (`optional` is a field, `hasUnless()` is
`!unless.absent()`). The three verbs stay records: `Read`, `Write` and `Invalidate` are genuinely
orthogonal states, and merging them would replace the sealed check with nullable fields. Owner:
`CachePlan`, `CompiledExpression`.

**An explicit key and a positional key are the same text, because one rule renders both.** A read
declaring `key = "#id"` and an invalidation declaring `key = "#p0"` on the same argument both pass
the value through `CachePlan.stringifyKey`, so they cannot disagree and a removal cannot silently
miss the entry the read created. The shipped shape needed an equivalence proof here — the absent key
encoded `[s5:alice]` while `key = "#id"` concatenated `alice`, so a query and an invalidation
written against one argument addressed different entries, and `key = "#root.args"` wrapped the list
in an `aO[...]` part instead of the multi-argument form. One conversion rule removes the question
rather than answering it.
`Key` is one final class with five internal fast/fallback shapes — a constant folded at resolution
(`ofConstant`), a bare non-varargs parameter slot (`#id`/`#p0`), a zero-SpEL `ConcatTemplate`
(merging `keyPrefix` and `OpPlus` chains recognized by `CompiledExpression.concatTemplate`,
requiring at least one proven `String` operand on every `OpPlus` node and no `#result` or `#root`
reference; `CachePlan.Key.Concat` precomputes `checkBlank = false` whenever any SpEL literal before
`keyPrefix` is non-blank so steady-state L1 hits skip the O(|key|) whitespace scan, and leaves
`canBeContainer = null` when every slot's declared parameter type is final and non-container), a compiled `KeyTemplate` (`ofTemplate`), or a general compiled expression — so a
constant key carrying a retained expression is not representable, the common single-id, prefixed-id,
and multi-parameter concat forms skip `ZetaEvaluationContext` allocation entirely (writing straight
into a pre-sized `StringBuilder`), and the hit-path `resolve` call stays monomorphic. A context-free
expression is folded to its text there; a constant `null`, or one that folds to a blank string,
fails startup instead of throwing on every call.
Arrays are no longer key material at all (a container result is refused); what remains of the old
normalizer serves `Method.invoke`. A varargs tail stays off the single-argument fast path so the
value lookup can return the whole array (or the expanded arguments) intact, and the lookup
normalizes every shape to a component-typed array: a packed
tail is returned as-is, an expanded tail is copied with `java.lang.reflect.Array` (so a
`String...` always yields `String[]`, never an `Object[]`), one expanded value is wrapped rather
than returned as a scalar, and zero expanded values yield an empty array instead of `null`. A
generic interface erases `T...` to `Object[]`, so a call through that view hands the implementation
an `Object[]` container even when it declares `String...`; that container is copied element by
element into the declared component type before a refresh is packed. The
same normalizer adapts every non-varargs array parameter (`T[]` erases the same way), not only the
last one, and the adaptation is recursive: a `String[][]` parameter accepts an `Object[]` of
`Object[]` rows. Without that copy a generic `find(T[] ids)` left the first parameter as
`Object[]`, so the reflective refresh failed with `IllegalArgumentException: argument type
mismatch`, and a `String[]...` tail failed earlier in `Array.set` with `ArrayStoreException`. A
nested tail counts as packed when every element is already the declared row type or is an
`Object[]` row that the same recursive copy adapts; a row of a primitive-array component type can
only arrive erased as an `Object[]`, so asking whether that row's own component type was primitive
read a packed `int[]...` tail as one element and `Array.set` failed with
`IllegalArgumentException`. The same normalizer packs the arguments before a reflective background
reload, because `Method.invoke` requires exactly `parameterCount` arguments with every array
element assignable to its declared component type. A custom `MethodInvocation` may report fewer arguments than the method
declares; the fixed-slot loop stops at `args.length`, so a multi-parameter varargs method cannot
throw `ArrayIndexOutOfBoundsException` before a refresh, while the missing fixed slots stay `null`
and a missing tail becomes an empty array. A reported tail that is not a plain `Object[]` is one
element of the declared component type, so a single empty row of a `String[]...` parameter stays one
row instead of collapsing to zero: the erased packed shape is exactly `Object[]`, while any other
array class is a row that `Array.set` was about to store. Owner:
`CachePlan.Key`, `CachePlan.stringifyKey`, `ParameterBindings.pack`,
`ParameterBindings.varargsTail`, `ParameterBindings.adaptArgument`.

**The plan binds to the group's most-specific method.** A JDK proxy reports the interface
`Method`, which may carry no parameter-name metadata and has no body, so `#root.methodName` and a
refresh need the group's most-specific method rather than the reported view.
`BridgeMethodResolver.getMostSpecificMethod` therefore runs once per candidate, followed by
`BridgeMethodResolver.findBridgedMethod`: a generic parent interface's erased view binds to the
child override that actually carries the verb, so a parent-interface call and a child-interface
call share one plan instead of splitting into an annotated child group and an unannotated bridge
group. The guard belongs to the scan root, not to the resolved method's declaring type:
`getMostSpecificMethod` answers with whatever that root dispatches to, and for a body inherited from
a superclass that implements no view that is the superclass's method — `UserServiceImpl extends
BaseService implements UserApi` resolves `UserApi.find` to `BaseService.find`. Rejecting a result
whose declaring class does not implement the view kept the interface method instead, so the
reflective refresh and the warm spec named a method with no body, and which view won depended on
the traversal order. The resolved method is handed to plan resolution, so the same `Method` serves
the annotation probe and the cached plan instead of being looked up again inside the mapping
function; a call that reaches the interceptor without a prior pointcut match (a manually built
proxy) resolves it on the first call only. Its result is stored in the plan: `#root.methodName`
derives from it, a background refresh invokes it, and it is the fallback source of parameter names;
the names themselves come from the annotation-declaring view (next paragraph). A JDK proxy class
borrows its business interfaces' plan table: `Proxy.isProxyClass` routes the scan to them, so the
proxy's generated final methods (which carry neither annotations nor bridge flags) never become the
resolution key and one interface is not compiled twice; the proxy's own entry shares the
interface's immutable plan map. Owner: `PlanResolver.classPlans`, `PlanResolver.scanProxy`.

**The expression's parameter names come from the method that declares the annotation.** A key is
written against the interface or base method that carries `@ZetaCached`/`@ZetaPut`/
`@ZetaInvalidate`, so that method owns the names: an interface `load(String userId)` and an
implementation `load(String id)` must not make `key = "#userId"` fail startup as an unknown
variable. `parameterNames` therefore prefers the view that declares the verb annotation, then the
most-specific method when the declaring view has no metadata, then any remaining view. The
plan is held in a per-user-class table, so one interface method with two implementations resolves
two plans. When the reported method and the most-specific method differ, the same plan instance is
stored under every view that contributed it.

**Resolution validates the whole method, not the last view.** A method can be reached through the
implementation, a generic bridge, a generic interface and several unrelated interfaces, and
`Class.getDeclaredMethods()` order is unspecified. The scan therefore groups every candidate method
by its bridge-resolved most-specific method first and resolves the group once. Interface-declared
specifics are folded by signature before that grouping: an interface generates no synthetic bridge,
so two super-interfaces that both declare `String m(String)` keep two distinct `Method` objects even
when a child interface extends both without redeclaring the method. The fold keeps the most specific
declaration of that signature: a sub-interface dominates its parent, a covariant return type
dominates the wider one, and an exact tie keeps the first view. Without that rule two unrelated
interfaces declaring `Object m(String)` and `String m(String)` made the plan's `specific` method
(and therefore the reflective refresh target and parameter-name fallback) depend on interface order.
The
previous shape grouped on the raw `Method`, so `@ZetaCached` on one sibling and `@ZetaPut` on the
other never met in one `resolveVerb` call and the startup conflict check disappeared; when only one
sibling carried the verb, the other view was absent from the plan table and a call through it
silently bypassed the cache. Owner: `ZetaCacheInterceptor.resolveProxyPlan`,
`PlanResolver.groupViewsBySignature`. A compiler-generated
bridge is never a parameter-name source: it can carry synthetic metadata and it dominates the
interface it bridges, so including it in the fallback could outrank the real interface names with
`arg0` and break `#userId` bindings. The fallback skips every bridge and scans only source views. A verb on the
implementation method still wins over the same verb on a view when the implementation dominates
that view, because the maximal-view comparison drops the dominated declaration; an inherited
superclass method and a newly implemented interface are unrelated, so their attributes must agree.
Every verb is read with `MergedAnnotations.from(method, SearchStrategy.DIRECT)`, not a
type-hierarchy search. A method that declares no annotation at all is skipped before that scan: a
composed annotation is itself declared on the method, so the merged view cannot carry a verb there,
and the scan would otherwise run for every unannotated method of a cached bean and each of its
inherited views. The three verb annotations are `@Target({METHOD, ANNOTATION_TYPE})`, so a
team can define a composed annotation such as `@UserCache`; `MergedAnnotations` resolves it and
applies its `@AliasFor` overrides. `DIRECT` searches the method itself and its meta-annotations but
not its declaring type's supertypes: the existing view loop already visits every interface and
superclass, so a hierarchy search there would return the first interface's annotation and hide the
second interface's different attributes — exactly the conflict the maximal-view comparison must see.
A missing composed-annotation path was a silent cache bypass: a method annotated with a team-local
`@UserCache` carried no direct verb, the pointcut did not match, and every call ran the body with no
warning. Repeated invalidations are one `Verb` carrying a list; a read or write is one annotation.
`Verb` is one record whose declaration payload is the annotation (or the invalidation list), so the
three shapes share a single type without a sealed hierarchy of forwarding records, and a bridge is
still skipped before the walk. A bridge is skipped before the walk, so it cannot lend
its bridged method's verb to the bridge view. Owner: `PlanResolver.classPlans`, `buildPlansForGroups`,
`declaredVerb`, `Verb`.

**A specialized signature without a bridge is folded into the parent view.** `javac` emits a bridge
when a class implements a generic interface, but a child interface that specializes its parent’s
type variable only redeclares the method: `UserRepository extends CrudRepository<User, Long>` with
`Optional<User> findById(Long id)` produces no `findById(Object)` bridging the two. Grouping by the
erased signature therefore split `findById(Object)` from `findById(Long)` into an unplanned parent
group and a planned child group, so a call through `CrudRepository` served the body with no cache
entry, and an invalidation declared on the parent view skipped the removal entirely — the silent
form of a stale entry, invisible until the TTL. `resolveGenericInterfaceOverride` resolves the
parent method’s parameter types against each interface between its declaring type and the root
with `ResolvableType.forMethodParameter`, then folds a declaration whose erased parameter types
match the resolved ones into the group. It runs after, not instead of, the most-specific lookup: an
intermediate interface that only redeclares the erased signature must not end the walk early. A
method whose parameters hold no type variable answers without allocating a `ResolvableType`, and a
candidate that resolves back to the erased signature is skipped, so `foo(T)` and `foo(String)` in
one interface never merge. Owner: `PlanResolver.getSpecificMethod`,
`PlanResolver.resolveGenericInterfaceOverride`.

**The class-level default graph is gone; only the verb graph is walked.** `@ZetaConfig` used to
merge its `cache`, TTLs, triggers and key format across the bean's superclass chain and its
interfaces, and its failure record is why this resolver reads each type's `DIRECT` declaration
instead of one `TYPE_HIERARCHY` search: a single hierarchy scan cannot say which type contributed an
attribute, so `CompositeService implements UserReader, OrderReader` wrote orders into the `users`
namespace and gave the user method the orders soft TTL. With the attributes removed there is no
per-type default left to attribute, and the same walk answers only the question it can answer
honestly — which view declares the verb, and whether two maximal views disagree.
Owner: `PlanResolver.resolveVerb`.

**Inheritance dominance is a partial order, so every maximal view is compared.** Grouping by the
most-specific implementation method still leaves the superclass methods and every interface method
that the implementation inherits. Treating them as unrelated peers made a perfectly valid
`interface → base implementation → grandchild override` hierarchy fail startup: the base class
declared one value, the interface declared another, and the no-annotation grandchild made both
visible at once. The verb scan therefore filters the annotated views to the maximal ones under
declaring-type assignability, then compares their attributes: a class dominates its superclass and
the interfaces it implements, a sub-interface dominates its super-interface, and a dominated view
is that override rather than a peer. Filtering to maximal views, not folding into one running
winner, is load-bearing: with `SubInterface` extending `SuperInterface` and an unrelated
`OtherInterface`, scan order could visit `SuperInterface`, then `OtherInterface` (equal to the
current winner, so ignored), then `SubInterface` (which dominates the winner and replaces it),
hiding the real conflict between `SubInterface` and `OtherInterface`. A short-circuit that let an
annotated most-specific method win outright hid the same ambiguity for an inherited superclass
method: a subclass that kept its parent's `@ZetaCached` and newly implemented an interface declaring a
different `key` never compared the two, so the interface's declaration was silently ignored.
The view set is also deduplicated with `Method` equality because the class-plus-interface walk
reaches one method through several paths. Owner: `PlanResolver.resolveVerb`, `dominates`.

**The invocation's receiver is the target object, not the proxy.** Spring's
`MethodInvocation.getThis()` is the target the call was made on; `ProxyMethodInvocation.getProxy()`
exposes the proxy. `ZetaCacheInterceptor.resolveProxyPlan` unwraps a receiver that is itself an
`Advised` proxy before the verb runs; every evaluation context and the reflective refresh reuse
that receiver, except where it cannot reach the method's declaring view and the proxy can — the
case the next paragraph owns. The unwrap stops at
the first object that still implements every proxied interface **assignable to the reported
method's declaring type**, not merely the declaring type itself: a Spring Data repository proxy's
singleton target is `SimpleJpaRepository`, which implements `CrudRepository` but not the child
`UserRepository` that carries the annotation. Unwrapping through it made a parent-interface call
key the plan lookup on `CrudRepository` and silently bypass the cache, and made a background
refresh reflectively invoke a method the target class does not declare. An introduced (mixin)
interface is unrelated to the method's declaring type and is deliberately ignored: the target
never implements a `@DeclareParents`/`IntroductionAdvisor` view, so requiring it kept the
interceptor on a nested proxy and made every refresh re-enter the advice chain — the refresh
served the stale hit instead of running the body. A proxied child interface that _extends_ the
declaring type is still required, so the Spring Data guard above survives. A plain receiver is
answered from its published `PlanTable` without allocating an invocation-plan object; the proxy
path (`ZetaCacheInterceptor.resolveProxyPlan`) unwraps the receiver once, replaces a receiver that
does not implement the reported method's declaring view with the proxy that does, derives the
authoritative target class, looks up the plan table, and only then falls back to the proxy's
business interfaces. That replacement is what keeps a soft refresh on the chain the caller used:
Spring's `ReflectiveMethodInvocation.getThis()` is the **target**, so a Spring Data repository's
`SimpleJpaRepository` receiver reaches a child-interface query through a same-named erased
declaration (`findById(Object)`). Judging the receiver "invocable" because of that erased
declaration kept it as the refresh target, and every soft refresh then invoked the base
implementation directly — silently dropping the `@Query`, `@EntityGraph` and `@Lock` the repository
proxy applies — while the self-warm loader for the same method already went through the proxy.
Only a receiver that has no proxy behind it keeps serving the refresh itself (a custom
`MethodInvocation` without `getProxy()`, or a target that implements the declaring view); a
receiver that is the body does not pay for a proxy round trip. The fallback dispatches with
`targetClass` corrected to the annotated child view, so `#root.targetClass` agrees with the plan
even when the raw target implements only the parent, and it carries the same receiver rule: when the
plan answers only from the proxy's table, the interface view it was built from becomes the refresh
target too, because the receiver that made the primary lookup miss is exactly the erased base
implementation — a repository's `findById(Object)` — whose body is not the one the caller ran. A
non-static `TargetSource` is never asked for
a target by the resolver (`getSingletonTarget` answers `null`), so the refresh re-invokes the
receiver Spring already resolved for this call instead of taking a second lease on the source.
Calling a retained proxy re-enters this advice chain for the key being refreshed unless the call is
marked: a prototype or request-scoped bean served its own stale L1 hit as the "refreshed" value, or
blocked on a per-key refresh lock. The reflective call therefore arms the bypass marker for exactly
that proxy and plan, so only the cache read advice is skipped and the rest of the chain runs as it
does for a caller. A JDK proxy that is not an `Advised` proxy has no user class to name: its most specific interface view becomes the target class, so
`#root.targetClass` and the plan table never surface the generated `$ProxyN` class. Without that
view, a key built from `#root.targetClass.simpleName` changed with every generated proxy class, so
two calls through the same interface addressed different entries, and `#root.targetClass` exposed an
internal generated class to the expression. The proxy path carries the unwrapped receiver used by
`#root.target` and a reflective refresh. Every receiver goes through the same pipeline:
`ProxySupport.unwrap` returns a plain object unchanged, and a receiver that is itself an `Advised` proxy is
unwrapped to the object the body should run on. When the target-class table misses, the lookup also
tries the method's declaring-type table before giving up. Owner: `ZetaCacheInterceptor.resolveProxyPlan`,
`PlanResolver.cachedTable`, `ProxySupport.unwrap`, `ProxySupport.targetClass`, `PlanResolver.lookupPlanForMethod`;
`ZetaCacheInterceptor.ReadLoader.invokeTarget`.

**Multi-hop proxy walks detect cycles lazily by object identity.** Both
`ProxySupport.deepestSingletonTarget` and `ProxySupport.walk` guard against multi-hop `Advised`
singleton-target cycles (`proxyA -> proxyB -> proxyA`). Previously both checked only
`next == current` (a direct self-loop), so a two-or-more-hop cycle spun forever in the `while` loop
during plan resolution, invocation, or refresh-bypass target matching. Both methods now allocate a
`Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>())` only when the walk actually
encounters a second `Advised` layer (zero allocation for plain targets and single-layer proxies),
seed it with `candidate`, and terminate on `!seen.add(next)` — `deepestSingletonTarget` returns
`null` (matching dynamic target sources) and `walk` returns `current` (the last non-cyclic proxy).
Identity semantics avoid invoking arbitrary target `equals`/`hashCode` methods while inspecting AOP
chains. Owner: `ProxySupport.deepestSingletonTarget`, `ProxySupport.walk`.

**A repository hit answers from the proxy view's table without allocating a `ResolvedInvocation`.**
A Spring Data call is the one steady shape whose receiver cannot answer it: `getThis()` is
`SimpleJpaRepository`, or Boot's inner proxy, while the plan is published under the child interface,
so every L1 hit unwrapped the receiver, derived the authoritative class from its interfaces and
allocated a `ResolvedInvocation`. For a JDK proxy, `invoke` checks `!effectiveView.isInstance(target)`
(where `effectiveView = effectiveProxyView(proxyClass, declaring)` is the most specific business
interface assignable to the method's declaring type) rather than merely whether the proxy exposes a
more specific interface than `declaring`: an ordinary service `UserServiceImpl implements
UserService extends BaseService` implements `UserService` itself and stays on the target's own
table (so implementation-level annotations, `#root.target`, and `#root.targetClass` describe the
body rather than the proxy), while a Spring Data repository whose base implementation is not an
instance of `ChildRepo` looks up the plan directly through `resolver.lookupPlanForMethod(method,
proxyClass)` and dispatches on the proxy under `effectiveView`. For the two-layer case where the
receiver is an inner `Advised` JDK proxy, `fastPathPlan` dispatches on that inner proxy when its
own singleton target is plain and does not implement the view; otherwise the slow path unwraps the
nested bean chain. Owner: `ZetaCacheInterceptor.invoke`, `ZetaCacheInterceptor.effectiveProxyView`,
`ZetaCacheInterceptor.fastPathPlan`.

**A `final` method is accepted at resolution; CGLIB limits concrete classes.** Because `PlanResolver`
cannot observe the effective proxy mode across programmatic and JDK proxies, it does not reject or filter
`final` methods at resolution. An interface-declared method implemented as `final` on a bean intercepts
normally behind a JDK proxy; on a concrete class with no proxied interface view, CGLIB cannot override a
`final` method and the annotation stays inert by Spring's proxy semantics. Owner: `PlanResolver`,
`ZetaCacheAdvisor`.

**Resolution is the fail-fast boundary.** The advisor's pointcut calls the interceptor's plan
resolution while Spring decides whether to proxy a bean, so a configuration error surfaces at bean
creation instead of the first request. Resolution validates the whole verb: `@ZetaCached` is
exclusive (combining it with `@ZetaPut` or `@ZetaInvalidate` is rejected instead of silently
shadowing one verb), while `@ZetaPut` may carry one or more `@ZetaInvalidate` declarations so a
write can update one key and evict dependent keys or prefixes in the same method; a non-blank key,
a value return type for `@ZetaCached`/`@ZetaPut` (`void` and `Void` cannot produce a cacheable
value), every configured expression parsed with its role and method in the failure message, every
positional `#pN`/`#aN` reference in range, the slot table reserving every discovered name that spells
a positional alias (so `#pN` can only ever address parameter `N`, and an out-of-range alias fails
with the range diagnostic instead of answering with the parameter that happens to carry that name) —
`root`/`this`/`result` parameters stay legal because SpEL and the bound result resolve ahead of the
slot table and the table skips those names — and every other variable name known to the context —
checked by walking the parsed AST once, which also rejects every assignment or increment/decrement
(`#x = ...`, `#user.name = ...`, `#x++`, `#x--`), so a padded expression is still checked, a `'#p1'`
literal is not a reference, and the AST facts the invocation path needs — whether the tree is a pure
constant, whether it reads `#root`, whether it references a Spring `@bean`, whether it reads
`#result`, and whether it reads any other invocation input — are collected in that same walk and
packed into one `flags` word on the `CompiledExpression`. A named
variable such as `#userId` is rejected when no parameter names were discovered: the runtime context
is built from that same array, so it could only resolve `null`, and letting it through made an
`unless` or TTL silently degrade instead of failing startup. The message points at `-parameters` or
`#p0`. A SpEL function call (`#fn(...)`) is rejected for the same reason: no functions are
registered on the context, so every evaluation could only throw, and `unless`/TTL evaluation
swallows that throw as a DEBUG log. A cache expression is read-only: an accepted `++`/`--` would
mutate the caller's argument object on every evaluation (`#root.args[0].age++` did exactly that),
and an accepted assignment could change the state observed by the next phase. An indexer, selection
or projection without an explicit receiver applies to `#root` and is therefore dynamic, never
folded as a constant against an empty context; constant folding is reserved for nodes that cannot
read the invocation. Rejecting all of these at resolution keeps the key, TTL and `unless`
evaluations pure functions of the invocation; a declared parameter name is legal unless it is
reserved.
`#result` is admitted exactly where the caller declares it bound — a read key/TTL, a pre-invocation
key, and a `void`/`Void` invalidation do not bind a result. The alternative — compile or degrade per call — turns a typo into a
runtime log storm, lets a misconfigured cache address wrong keys until someone reads the logs, and
can run a business side effect before a write configuration error surfaces.

**An unresolved placeholder is a configuration error, not a SpEL expression.**
`hardTtl = "${my.ttl}"` handed to the SpEL parser is the shape this refuses: `$` is a legal
identifier and `{my.ttl}` an inline list, so the failure named neither the placeholder nor the
missing bean factory and surfaced as an EL1041E syntax error. The TTL attributes resolve through
the embedded-value resolver and reject any remaining `${` token, so a missing property fails
bean creation with the attribute role and the method. One check covers `hardTtl` and
`softTtl`; `key` and `unless` remain pure SpEL because `${...}` there is not an embedded value.
The shipped shape applied the same rule to `namespace` as well and had to reject a resolved
`"${users.cache}\0"` that silently missed every real `users` entry; with the attribute gone, the
TTL pair is the whole surface.
A resolver failure is wrapped with the attribute role and the method, so a missing property names
the annotation that owns it. The SpEL parser uses the bean factory's classloader so compiled
expressions resolve against the same loader as the rest of the context. A resolved placeholder is
**data, not expression source**: `PlanResolver.MethodResolution.ttl` checks `raw.contains("${")`
before SpEL compilation, resolves placeholders once via `resolvePlaceholders`, and hands the text
straight to `CachePlan.Ttl.ofLiteral` — accepting blank/`0`, keywords (`permanent`/`off`), integer
millisecond literals (with optional `L` suffix), and human-readable (`ms`/`s`/`m`/`h`/`d`) or
ISO-8601 (`PT...`/`P...`) durations, and failing with the role and method otherwise — so a
configuration value such as `1/0` or `T(java.lang.Runtime)` cannot become code the annotation
author never wrote. Non-placeholder attributes still parse literals and durations first through
`parseOptionalMillis` in `CachePlan.Ttl.of` before falling back to SpEL compilation and constant
folding. Owner: `PlanResolver.MethodResolution.ttl`, `PlanResolver.resolvePlaceholders`,
`CachePlan.Ttl.of`, `CachePlan.Ttl.ofLiteral`.

**Numeric TTL literals follow one range rule.** A digits-only literal (optionally signed) is
parsed as a `long`; a value outside the `long` range fails startup with a role-and-method error.
Every other spelling is SpEL: a context-free expression such as `60000L`, `+60000L` or
`60 * 1000` is evaluated at resolution and folded to a constant. A floating-point result
(`Double`/`Float`) — such as `1e3`, `1e20` or `9223372036854775808e0` — or `null` fails startup as
"must be an integral number"; a constant evaluation failure such as `1 / 0` is a startup error with
the role and method, not a per-call exception. A negative constant result also fails startup: SpEL
evaluates integer arithmetic in 32 bits, so `30 * 24 * 3600 * 1000` wrapped negative and the old
clamp silently degraded a 30-day TTL to the configured default; a signed literal keeps its explicit
clamp to `0`. The earlier floating-literal folder compared against
`2^63` instead of `Long.MAX_VALUE`: IEEE-754 rounds `Long.MAX_VALUE` up to `2^63`, so exactly
`9223372036854775808e0` passed and the narrowing cast saturated to the permanent sentinel. Rejecting
every `Double`/`Float` result removes that boundary instead of re-deriving it. A dynamic expression
is evaluated lazily and fails instead of degrading: a negative result other than `-1` throws with
the role and method, a floating-point result is rejected the same way as a floating-point literal, a
`BigInteger` or `BigDecimal` that is not exactly representable as a `long` throws instead of
silently keeping its low 64 bits (`longValue()` previously turned `-18446744073709551617` into `-1`,
a soft window the caller never disabled, and a value beyond `Long.MAX_VALUE` into a positive
lifetime), and a runtime evaluation failure propagates. `Ttl` is one final class: a constant holds
its folded millis with `expression == null`, and a dynamic write attribute holds its compiled
expression, role, and method, keeping every `evaluate` call site monomorphic without extra record
wrappers. Owner: `CachePlan.Ttl`.

**Constant folding is a whitelist, not a "reads no variable" test.** `CompiledExpression` records a
`pureConstant` fact while it walks the AST: no variable, no type, constructor, bean, member,
selection or projection node. Literals, operators and an indexer on a literal receiver still fold,
so `'global'` becomes a constant key and `60 * 1000` a TTL. Type (`T(...)`), constructor (`new ...`)
and `@bean` references are ordinary runtime SpEL — evaluated against the context's type locator and
bean resolver rather than rejected — so `AstInspector` marks them `referencesRuntimeCall` and keeps
them out of startup folding; a `@bean` reference also stays out of `referencesInvocationContext`, so
a bean-only expression evaluates against `emptyContext()` without allocating a per-call context and
`@validator.ok(#result)` remains legal on a self-warming method. Only function references
(`#fn(...)`) and mutations (`=`, `++`, `--`) are rejected outright. An unquoted inline-map key is
the one member node that does not read the invocation: `{ACTIVE: false}` parses the key as a
`PropertyOrFieldReference`, but the evaluator reads its name and never resolves it against `#root`,
and Spring treats such a map as a constant. The walk skips exactly the even-position
`PropertyOrFieldReference` children of an `InlineMap`, so
`unless = "{ACTIVE: false, DRAFT: true}[#result.status]"` keeps folding the map and a context-free
map-valued key stays context-free instead of building a `ZetaEvaluationContext` per call. Values and
computed keys are still walked, so `{a: #p0}` and `{T(...).KEY: 1}` stay dynamic. That distinction is
what lets resolution evaluate the fold without turning a per-call lookup into a startup constant.
Folding a key is what lets a zero-argument method declare `key = "'global'"` as one constant instead
of evaluating SpEL on every hit; folding a write TTL is what makes `prebuiltPolicy` reachable for
the arithmetic spellings a deployment actually writes. A folded key that evaluates to `null` or to a
blank string, and a constant expression that throws, fail startup with the attribute role and method
instead of surfacing on the first request. Owner: `CompiledExpression.AstInspector`, `CachePlan.Key`,
`CachePlan.Ttl`, `CachePlan.stringifyKey`.

### Argument snapshots, AOP order and evaluation context

**The loader snapshots the argument array it may reuse.** A soft refresh keeps the `ReadLoader`
after the foreground call returned, so the loader's `target` and `args` are the refresh's only
input; the reflective method comes from `PlanResolver.invocableMethods`, a per-resolver cache keyed
by `(method, target class)` that every refresh of that pair shares. An argument list with no array
is stored as-is:
the invocation owns that array and the caller
cannot mutate it. When an argument is itself an array, the read snapshots the argument array and
every array reachable from it once the `condition` admits the call — a rejected call never reaches
the key or the loader, so it must not pay the copy — and binds the loader to that snapshot; the
condition and the key keep reading the invocation's own array, so both see one view. The snapshot
point is settled per plan: a soft window can arm a refresh after the caller returns, so an array
signature with a soft window is copied before `zeta.get`; a constant `softTtl = -1` guarantees no
background refresh, so the copy waits for `load` and happens before `proceed()` — or is skipped when
no post-body expression reads the arguments — leaving a hit with zero copies. The loader
does not share the pre-body context in that case: that context is bound to the array the body
receives, so a post-body `unless` would read whatever the body wrote into it while a refresh of the
same key read the snapshot. A refresh invokes the target with a fresh copy
of the retained snapshot, so a body that sorts or overwrites an array in place cannot poison the
next refresh, and a foreground miss under a disabled soft window snapshots before the body for the
same reason. The plan's `mayContainArray` resolves an erased `Object`/`Cloneable`/`Serializable`
parameter against the scanned bean class, so a generic `findById(ID)` specialized to `Long` is
known to be scalar and pays no snapshot scan on every read; an unresolved type variable stays
conservatively array-bearing. The traversal inspects a
reference array element by element instead of trusting its declared component type: an
`Object[]`/`Object...` has component type `Object` even when its elements are arrays, so a
component-type test copied only the outer level and a refresh observed the caller's later mutation
of a nested `byte[]`. Each source array is cloned once and recorded by identity before its elements
are visited, so a repeated array resolves to its existing clone and a self-referential graph such
as `Object[][] a; a[0] = a` keeps its cycle instead of overflowing the stack or expanding without
bound; a flat argument list, and a reference array whose elements are not arrays, allocate no
identity map. A non-array mutable argument is still
shared, which is why a method whose body
depends on mutable or request-scoped state must not declare a soft TTL. The one-shot advice chain
field holds only that chain and is thread-confined to the invocation thread: the foreground `load`
claims it once and clears the field, and `release()` clears it before `get` returns, because a
retained loader must never keep the chain (and its proxy state) reachable after the call; a refresh
never reads or resumes it. The loader also caches the invocation thread's one
`ZetaEvaluationContext` and clears it on release: the pre-body key or condition and the post-body
`unless` share it, so a miss that configures both builds one context instead of two. A refresh thread never reads that field and builds its own context, so a
retained loader still holds no evaluation state. `release()` also clears the invocation thread
itself. The loader is retained for the entry’s whole TTL, and a final `Thread` field kept the
thread that served the first miss reachable for as long as the entry lived; on a Java 21 virtual
thread that is the finished `VirtualThread`, its `ThreadLocalMap` and its context class loader, one
per key, so a long-TTL deployment retained millions of dead threads. The field is non-volatile and
written only by that thread: another thread can only ever observe the owner or `null`, never itself,
so the identity test alone separates the foreground thread from every other one, and the owner
observes its own clear by program order. Owner:
`ZetaCacheInterceptor.ReadLoader`, `ParameterBindings.snapshot`.

**The failure this closes (a refresh that corrupts its own input).** `ReadLoader.invokeTarget`
passed the retained snapshot straight to the body, and `ParameterBindings.pack` returns the same
array when the reported shape already matches, so a body that sorted or overwrote an array in place
mutated the snapshot: the first refresh returned the pre-call value and every later refresh loaded
from the mutated one. The same missing isolation let a miss under `softTtl = -1` evaluate `unless`
against the array the body had just rewritten. The target now receives a fresh copy on every
refresh, and a disabled soft window snapshots before `proceed()` on a foreground miss. Owner:
`ZetaCacheInterceptor.ReadLoader.invokeTarget`, `ZetaCacheInterceptor.ReadLoader.load`,
`CachePlan.Read.of`, `ParameterBindings.of`.

**A custom `MethodInvocation` may report a null argument array.** Spring's
`ReflectiveMethodInvocation` reports an empty array, but the AOP Alliance interface does not require
it, and the key plans, the evaluation root and `ParameterBindings.snapshot` all read `args.length`.
The interceptor normalizes `null` to the shared empty array at its entry, the one boundary that owns
the argument contract, so a test stub or a third-party invocation cannot fail a call with an NPE
before the key or the body runs. Owner: `ZetaCacheInterceptor.invoke`.

The class's table is an instance-scoped `ConcurrentHashMap<Class<?>, PlanTable>`, where each
`PlanTable` holds the user class plus its immutable `Map<Method, CachePlan>`. It is keyed by every
class asked about; `ClassUtils.getUserClass` normalises a CGLIB proxy once, when the proxy's entry
is registered, so a CGLIB bean's pointcut question and first invocation share one resolution
instead of compiling every expression twice, and the hit path never calls `getUserClass`. The
resolver owns the table instead of attaching it through a `ClassValue`: a plan retains application
`Method`s and compiled SpEL, and a parent-loader framework interface key (`CrudRepository`, a shared
callback) would keep that value on a `Class` that outlives the context, pinning the application
classloader. The map is released with the Spring context. A
JDK proxy class is routed to its business interfaces before any scan: `Proxy.isProxyClass` takes
the maximal proxied interfaces (infrastructure interfaces such as `SpringProxy`, `Advised` and
`DecoratingProxy` excluded), a single one lends its table to the proxy, and several are scanned
together with each view resolved against the interface hierarchy. The proxy class's own generated
methods carry neither the annotations nor the bridge flags, so scanning them split a generic parent
interface method from its annotated child override and left the parent view unplanned — a silent
cache bypass for a Spring Data repository called through `CrudRepository`. The invocation reads the
map with the invocation's target class; a CGLIB proxy class delegates
to the user class's immutable table once, so the hit path performs one map read and one map
lookup with no key allocation, no `getUserClass` name probe and no reflection. Every view of an
annotated group is stored under its own `Method`, so a method from any implemented interface answers
with the table lookup alone; a method reported by a proxy class the user class does not declare
falls back to the declaring type's table (the nested interface-proxy case) and then to the
most-specific user-class method. `AopUtils.canApply` stops at the first matching
method, and a JDK proxy matches each method lazily on its first call, so the first pointcut question
about a class — not the first match — scans every candidate method of that class once. The pointcut
also carries a `ClassFilter`: Spring otherwise asks the resolver about every method of every bean,
including JDK infrastructure, `AopInfrastructureBean` implementations and third-party framework
classes, and each question permanently caches that class's (usually empty) table. The filter skips
`java.*`, `javax.*`, `jakarta.*`, Spring/AOP infrastructure and `sun.*`/`jdk.*` packages, but
admits every JDK proxy class first: a Spring Data repository's generated proxy lives in a framework
package while its business interfaces carry the annotations. `org.springframework.data.*` is exempt
from the Spring negative for the same reason one layer down: `SimpleJpaRepository` and its peers are
the target a single-layer proxy or a `RepositoryProxyPostProcessor` chain is built over, and
filtering them out disabled the advice silently while every method of the business interface
carried a verb. A CGLIB proxy keeps its user class's package name, so it is not filtered.
The scan builds the table in a local map and publishes it only after the whole scan succeeds with
`putIfAbsent`; a throwing scan publishes nothing, so a malformed second verb fails bean creation and
the class is retried instead of being half-validated, while a concurrent duplicate scan is harmless
because the tables are immutable and the first one wins. A later question about a view of the class
is one lookup — present means a verb method, absent means an unannotated method — with no annotation
scan and no most-specific lookup; only a method reported by a proxy class the user class does not
declare can still take the fallback. The pointcut and the
scan filter `Object` methods (both `Object`-declared and overrides of `toString`/`hashCode`/`equals`),
static, private and non-bridge synthetic methods. A final method is not filtered, because an interface view behind a JDK proxy can still make it interceptable. The interceptor already
skips `Object`-declared calls at invocation; matching them in the pointcut would create a proxy whose
annotated `toString`/`hashCode` is silently never cached.

**Advice order brackets the transaction.** `ZetaCacheAdvisor.ADVICE_ORDER` is
`LOWEST_PRECEDENCE - 1`: inside method security (order 100), outside the default transaction
interceptor. The body runs inside the transaction because the read's loader proceeds into it,
while a write or an after-the-fact invalidation runs only after the transaction completed — a
rollback can never leave a cache side effect. The read fill keeps the same boundary by never storing a value that may
include the transaction's own uncommitted writes: a caller-affine read inside a read-write
transaction goes through `loadIsolated` and commits nothing at all, while the shared and batch paths
read on the dedup executor (committed data) and store inline under the pre-read stamp. Deferring that
store to `afterCommit` was both ineffective and unsafe: the leader runs on the dedup pool, where no
transaction context exists, so the hook only fired when a test or a direct executor put the leader on
the business thread — and there the deferred pre-read stamp could outrank an invalidation the same
transaction registered after it. A key expression that does not read `#result` is
resolved before the body, outside the transaction, so a null argument or a null key fails before the
business side effect. Both hard and soft `@ZetaPut` TTLs, along with `unless` and any `#result`-dependent key,
wait for the body's return (and, for a TTL, for the result to be non-null, not vetoed, and have a non-null key), because a synced `@ZetaPut` broadcasts only a versioned invalidation and allows permanent TTLs. Only an expression that actually reads `#result` needs the returned value. A
result-dependent `@ZetaPut` key that resolves to null skips the write instead of failing after the
body: the side effect has already committed, so a null key (for example `#result?.id` on a generated
id that is absent) behaves like `unless = true`, and the caller keeps its value without the cache
recording it. The previous shape used `resolve` and threw `IllegalStateException` after the
transaction committed, turning a successful write into a 500.
`@ZetaInvalidate(beforeInvocation = true)` runs before the transaction begins, which is also why it
bypasses after-commit deferral. A custom transaction order that places the transaction outside makes
the facade defer the write itself, so both configurations stay correct.

**No host AOP setup required.** An advisor bean is applied only when an auto-proxy creator exists,
and Spring Boot installs one only when AspectJ is on the classpath or another `@Enable*` feature
registers one. Relying on that would make the three annotations silently inert in a plain
`spring-boot-starter` application, so `ZetaAnnotationAutoConfiguration` registers the same
infrastructure-only creator Spring's own `@EnableCaching`/`@EnableTransactionManagement` register
(idempotently, upgrading rather than duplicating an existing one) and declares its advisor
`ROLE_INFRASTRUCTURE` so that creator considers it.

**A background refresh is a separate loader seam, never a resumed advice chain.**
`MethodInvocation.proceed()` is single-shot and not thread-safe, so it serves only the first,
synchronous load on the invocation thread — which is why the body keeps its transaction, security
context and MDC. The loader owns that one-shot chain: `load` claims it at most once, and the
foreground read clears it in a `finally` when it returns. A refresh never touches the chain, so a
refresh task that retains the loader after the caller returned (bounded by the engine's refresh
timeout) pins neither the proxy chain, the target and original advice state nor any evaluation
state. A later refresh invokes the group's most-specific method reflectively, outside the
transaction interceptor and without method security. When the target implements only the method's
parent interface, that method is erased on the target (Spring Data: `SimpleJpaRepository
.findById(Object)` for `CrudRepository<T, ID>`). The plan carries the widest bridge signature the
declaring class generated; an interface never generates a bridge, so a repository child interface
has none. A three-level generic hierarchy generates a `Number` and an `Object` bridge, and selecting
the first one made the bridge lookup depend on `Class.getDeclaredMethods()` order, so the widest is
the stable signature carrier. `PlanResolver.targetMethod` therefore tries the bridge, then
walks the plan method's declaring-type supertypes for `findErasedMethod` on a common parent the
target actually implements, resolves it with `BridgeMethodResolver.getMostSpecificMethod`, and
claims reflective access on the selected method. The walk skips static and private declarations and
chooses the most specific accepting overload: a same-signature static helper otherwise ran instead
of the body, and an `Object`/`CharSequence` overload pair could resolve to `Object` depending on JVM
order. It visits the whole reachable supertype graph and compares every candidate declaration
before returning: a diamond where `LongRepo extends RootRepo<Long>, NumericRepo<Long>` reaches
`RootRepo.find(Object)` first and used to stop there, hiding the more specific
`NumericRepo.find(Number)`; the result now depends on specificity, not interface declaration order.
`invocable` rejects a static method that `getMostSpecificMethod` finds on the target
for the same reason. The fallback to the reported interface method claims its reflective access
before the visibility test, so an implementation in a closed package can still refresh through an
open package-private/interface view. Without the erased walk a soft TTL on `UserRepository.findById(String)`
refreshed every time with "object is not an instance of declaring class", so the stale value was
leased until its hard TTL instead of being replaced — the previous shape trusted `erasedBridge`
alone and kept the specialized interface method. Without the access claim the same refresh failed
with `IllegalAccessException` when the implementation class or its package was not exported to the
caller's module. That is true even when the refresh executor runs the task inline on the caller's
own thread (`CallerRunsPolicy`, a synchronous test executor). `PlanResolver.targetMethod`
claims access and then checks `canAccess(target)`: when the plan's implementation method cannot be
opened but the reported interface method can be invoked, the interface method is used instead.
Invoking the public interface method still dispatches to the implementation, so a package-private
implementation in a module that does not open its package no longer turns every refresh into an
`IllegalAccessException`. The supertype walk records each visited type, so a diamond of repository
interfaces is scanned once per resolution instead of once per path. The invocable cache is keyed by
the target class and, per entry, by the plan's specific `Method` (or the `(specific, reported)` pair
when a different view reaches the same plan), so a refresh lookup compares two methods instead of
recursively hashing the whole `CachePlan.Read` and its compiled expressions.

The engine therefore hands a loader two entry points — `CacheLoader.load` for a foreground miss and
`CacheLoader.reload` for a refresh (the default delegates to `load`) — and the annotation
interceptor implements `reload` as the reflective call. A refresh failure is thrown back
through `reload`, so the engine's WARN and closed-retry-window path applies exactly as for a plain
loader. The refreshed value is written to the local L1 only; a method whose body depends on
request-scoped state must not be given a soft TTL. The foreground side is a synchronous contract:
when `CacheLoader.load` runs for a caller-runs read, it completes on the calling thread before
`Zeta.get` returns, and a same-key follower's loader is never invoked at all. The annotation loader
therefore releases its one-shot chain in a `finally` after `get` returns; that clear cannot race a
first load that is still running. A future engine that moves the first load off the caller's thread
must change this contract and the loader's ownership model, not just the executor.

**One context per foreground call, reused across its phases.** A context is built from the call's
immutable inputs — the unwrapped target, the resolved class, the group's most-specific method, the
arguments and the plan's parameter slot table. The pre-body key and condition share one context; they cannot observe a result. On a write, the pre-body
context is reused when it exists; otherwise one post-body context binds `#result` and serves
`unless`, a result-dependent key and every TTL evaluated at write time, so the same call does not
rebuild a context for each expression. A read loader caches the invocation thread's one context:
the pre-body key or condition and the post-body `unless` share it, and
`release()` clears the owner-thread marker and the field before `get` returns. A refresh thread
compares the owner thread and builds its own context. A refresh that runs inline on the owner thread after release (a caller-runs executor, a
direct executor, or a pooled web thread reused by a later request) must not re-populate the field
either: the cleared marker turns that path into a stack-local context, so a retained loader cannot
pin an evaluation context and its bound business value forever. The same thread check gates
`load`: `proceed()` is resumed only on the invocation thread; a load reported elsewhere runs the
body reflectively rather than corrupting the invocation's transaction/security context. No context
is cached beyond the call; the pre-body context serves the post-body phase only because the two
phases never overlap, so the owner-thread plus released check and the release itself are the whole
state machine and an off-thread evaluation cannot read a half-released foreground binding. The
plan claims the method's reflective access once at resolution, unconditionally: under JPMS a public
member is not necessarily accessible when the package is opened but not exported, and setting the
accessible flag also lets `invoke` skip the caller-sensitive access check; a refresh that invokes
the plan's method therefore pays the invocation only, and `PlanResolver.targetMethod` claims
access on a fallback method when it has to select one.

**The context shares reflection caches within one interceptor and stores no variable state.**
`ZetaEvaluationContext` implements `EvaluationContext` directly and returns one
thread-safe `ReflectivePropertyAccessor(false)` and one method/constructor resolver set from an
`ExpressionSupport` object, so the accessor's reader/type-descriptor caches survive the phase that
first resolved a property. Writes are disabled at the accessor itself, matching the read-only
contract and avoiding the writer cache; `setVariable` rejects assignments as before. The support is created by `PlanResolver` (the interceptor's plan
source), not a static field:
those caches strongly reference `Class`/`Method`/`Field`/`TypeDescriptor`, and the type locator
captures a classloader. A JVM-wide static set pinned application classes across a DevTools restart or
a second Spring context and could resolve `T(com.app.Type)` against the wrong loader; the support
uses the bean factory's classloader when one is available. `setVariable` rejects every write and the
context keeps no assignment map, so a cache expression cannot introduce state that a later phase
observes. A `StandardEvaluationContext` also allocates a variable map in its constructor and accepts
eight setter calls for delegates this context already owns as constants; implementing the interface
keeps the per-phase object to the fields it actually reads. The root is built once per foreground
call and reused by the phases that share it; a constant-key hit never builds one at all.
`create` always takes
that plan source's support; a direct caller or test builds one with `ExpressionSupport.defaults()`.

A context-free expression evaluates against `ExpressionSupport.emptyContext()`: the same read-only
accessors, converters and type locator, no variable map, no bean resolver, no write path. It must
belong to the same support as the phase contexts rather than to a static field, for the three
reasons above; it is also what makes a constant fold trustworthy, because `T(app.Type)` in a folded
key resolves against the bean factory's loader while an expression such as
`T(System).props.clear()` has no writable accessor to reach.

Owner: `ZetaCacheInterceptor`, `PlanResolver`, `CachePlan`, `ZetaEvaluationContext`, `CacheLoader`,
`ZetaCacheAdvisor`, `ZetaAnnotationAutoConfiguration`.

**Annotation lookup is Spring's; the questions Spring cannot answer stay explicit.** Verbs are
read with `MergedAnnotations` and `SearchStrategy.DIRECT` — a hierarchy search would return the
first interface's declaration and hide the second interface's differing attributes, which is
exactly the conflict the maximal-view check must see — with a repeatable container for
`@ZetaInvalidates`. Bridges are folded with `BridgeMethodResolver` and the reflective target is
selected with `AopUtils.selectInvocableMethod`. Two questions remain hand-written because each
answer must not depend on `Class.getDeclaredMethods()` order: which view of one method group is
its most specific (`collectScanClasses`, `groupViewsBySignature`,
`resolveGenericInterfaceOverride`), and which of two independent declarations is a startup error
rather than a scan-order choice (`chooseWinner`, `mergeAnnotation`). Two maximal views that declare
the same attribute differently still fail startup, and no method attribute can mask the
disagreement. What the layer never re-implements is the parsing itself: the unknown-variable check,
the TTL negative/range guard and the AST inspection are validations a framework does not provide.

The removed machinery and its replacement:

| Removed                                                     | Replaced by                                                                                               | Failure mode accepted                                                                                                                                                                 |
| ----------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `InvocationArguments` (288 lines)                           | `ParameterBindings.pack`/`varargsTail`/`adaptArgument`/`snapshot`                                         | None: the varargs/erased-array shapes are still adapted for `Method.invoke` and `#pN`; the cycle-preserving snapshot keeps its `IdentityHashMap`.                                     |
| `TargetMethodResolver` (337 lines)                          | `PlanResolver.targetMethod` + `findErasedMethod`, memoized per resolver                                   | None: the reflective target is resolved once per `(method, target class)`; a second resolver re-resolves it.                                                                          |
| `CacheFailure`/`CacheFailurePolicy`/`CacheVerb` (199 lines) | `TaskErrors.report` in `ZetaCacheInterceptor.store` and `ZetaCacheInterceptor.applyInvalidationAfterBody` | A committed write or an after-body removal reports through `ZetaErrorListener` (or logs at WARN) and returns; a failed before-body removal still throws. No pluggable failure policy. |
| SpEL constant-boolean `condition`/`unless` check            | runtime coercion in `CompiledExpression.evalAdmission` / `evalVeto`                                       | A non-boolean constant condition/unless coerces at evaluation time instead of failing startup (AST variable, function and mutation checks stay in `AstInspector`).                    |
| typed key body + its decoder (`DefaultKey`, `KeyEncoding`)  | `CachePlan.stringifyKey`: `String` verbatim, any other scalar by `String.valueOf`                         | `Long 42` and `Integer 42` share one entry; a container result is refused; the caller owns the text.                                                                                  |
| final-method startup check (`requireInterceptable`)         | Spring's proxy limitation, documented                                                                     | A `final` method on a concrete class is not interceptable by CGLIB; the annotation is inert.                                                                                          |

Owner: `PlanResolver`, `CachePlan`, `ZetaCacheInterceptor`, `ParameterBindings`,
`CompiledExpression`, `CachePlan.stringifyKey`.

**SpEL uses standard Spring semantics with a plain-text placeholder boundary and read-only enforcement.**
`ZetaEvaluationContext.ExpressionSupport` wires `StandardTypeLocator`, `BeanFactoryResolver`,
`ReflectiveMethodResolver`, `ReflectiveConstructorResolver`, and read-only
`ReflectivePropertyAccessor(false)`: `T(...)`, `new ...`, and `@beanName` are available exactly as
in any other Spring expression because an annotation attribute is a compile-time constant written
by the same developer who writes the method body. The external-input boundary is the `${...}`
placeholder layer, which resolves to plain text (TTL literals, keywords, durations, or
`pattern` text) and never reaches SpEL. Expressions remain strictly read-only — `AstInspector`
rejects `#fn(...)` and mutations (`=`, `++`, `--`), and `setVariable` throws — and `#root`
deliberately omits the `Method` object (`target`, `targetClass`, `methodName`, `args` only).
`ClassNameAccessor` (targeting `Class.class` specifically, placed ahead of
`ReflectivePropertyAccessor(false)`) answers `name` and `simpleName` on a `Class` target so
`#root.targetClass.name` reads `Class#getName()` instead of accidentally resolving a represented
class's own static `getName()`, without intercepting non-`Class` property reads. Owner:
`ZetaEvaluationContext.ExpressionSupport`, `ClassNameAccessor`, `ZetaEvaluationContext.Root`,
`CompiledExpression.AstInspector`.

## Annotation reads

**The annotation read is caller-affine.** `CachePlan.readPolicy` sets
`GetPolicy.callerRunsLoader = true`, so the elected leader of a first miss runs
`MethodInvocation.proceed()` on the invocation thread: the body keeps its transaction, security
context and MDC. `SingleFlight` still deduplicates a same-key follower onto the leader's future;
the executor never owns the advice chain. A transaction-aware caller is isolated further: the
reader runs on its thread with no published flight (see [Read path](cache-engine.md#read-path)). The
`ReadLoader` reflective fallback exists only for a load reported from another thread (a custom
`SingleFlight`/executor) and for background refresh, where `proceed()` is unavailable by
contract. Owner: `CachePlan.readPolicy`, `ZetaCacheInterceptor.ReadLoader`,
`HotKeyCache.loadAndCache`.

**A fresh hit is served before the loader exists.** Every annotated read used to build its
`ReadLoader` — the plan, the target, the class, the argument view, the thread, the one-shot chain —
hand it to `get`, and drop it in `finally`, on the path where L1 already held a fresh value and no
body could run: one allocation per served read, plus a `ParameterBindings.snapshot` for an
array-capable signature under a soft window. `HotKeyCache.getIfFresh` answers that case from the entry: it probes L1, applies the same
hard-expiry eviction and soft-expiry test `get` applies, and records the same request hit and the
same access count. The counting is the load-bearing part — a probe that stayed silent would make
every hit of a genuinely hot key invisible and the key would cool while still hot, so the probe
exists next to `peek`, which is stats-quiet, rather than replacing the read path with it.
`ZetaCacheInterceptor` holds the engine directly: `ZetaAnnotationAutoConfiguration` is gated on the
`HotKeyCache` bean, so the advice never exists without it. A miss and a soft-expired entry both
answer `null` and fall through to the unchanged full path, so stale-while-revalidate, SingleFlight
and the caller-affine body keep working exactly as before. Owner: `HotKeyCache.getIfFresh`,
`ZetaCacheInterceptor.read`.

**The fresh-hit probe stays internal; the cache-only request read is its own verb.** `Zeta` does
not expose `getIfFresh`: it answers `null` for a soft-expired entry without counting the miss, so a
public caller that stopped at `null` would count the hits and none of the misses, inflating the hit
rate, and report a stale-but-servable entry as absent, losing the availability `get` provides
while it refreshes behind the caller; a caller that answers `null` with `get` should have called
`get` in the first place. The name states the predicate, `fresh` (inside the soft window), not
`present`: a resident past its soft deadline is present and still answers `null`, whereas
Caffeine's `getIfPresent` would serve it. Its `report` flag and the partial read stay internal, and
its caller — the interceptor — keeps its own miss / full-path ownership. Owner: `Zeta`,
`HotKeyCache.getIfFresh`.

**The cache-only request read is a distinct verb, never a `get` overload.** `getIfPresent(key, report)`
and `getAllPresent(keys, report)` (with a `report = true` default overload) are the public cache-aside
request read: a fresh resident is served and counted exactly like a `get` hit (`requestHits` plus
an access record; `report` controls only entry into the Worker reporting plane, and the hit stays on
the table's normal read path so real traffic feeds L1 recency), and every absent, hard-expired,
soft-expired or empty outcome increments `requestMisses` once and answers `null` / omits the key.
It never invokes a loader, enters SingleFlight, consults a breaker,
arms a refresh, offers warming or applies loader admission, and accepts no TTL options. A
hard-expired entry is evicted on the way out; a soft-expired entry stays resident because another
`get` may still serve it as stale. The failure it closes: an application with its own cache-aside source had only
`get(loader)` (forced to wrap its source as a loader, with no counted cache-only read when it
chose not to cache) or `peek` (no counting, no detection, so a hot key read only through it cools
while still hot). Why this is not the previously rejected cache-only `get`: the old objections were
partial counting (this counts one outcome per distinct key, including misses), silent stale service
(a soft-expired entry is a miss here, never served stale without a refresh) and ambiguous policy
semantics (no `GetPolicy`, so no default `SOFT_REFRESH` hole and no write-time TTL pretending to be
read-time). The double-count trap remains a caller contract, documented and tested: a `null` from
`getIfPresent` is the caller's cue to load and `put`, not to call `get` on the same key. Owner:
`Zeta.getIfPresent`, `Zeta.getAllPresent`, `DefaultZeta`, `HotKeyCache.getIfPresent`, `HotKeyCache.getAllPresent`.

**Reads declare no TTL: lifetime is decided when the entry is created.** An explicit `put` /
`@ZetaPut` declares hard and soft lifetimes through `PutPolicy`; an implicit fill (a read-through
miss, an absent-key refresh, a prewarm, a cold peer `REFRESH`) uses the declaring read plan's static
`TtlDeclaration` when it declared one, else the key's pattern `Ttl`, else the live global
`zeta.cache.hard-ttl` with a disabled soft window. `GetPolicy` is now `(stalePolicy, report,
callerRunsLoader)` only. `@ZetaCached`'s `hardTtl`/`softTtl` are static plan-time declarations: an
expression reading invocation arguments/`#root`/a bean fails startup, and when the method declares
`pattern` the folded declaration is registered as that pattern's `Ttl` so read fill,
prewarm, refresh and renewal agree. Soft refresh and value-only refresh preserve the resident's
stored soft/hard durations; the explicit-duration `prewarm`/`prewarmAll`/`HotContext.prewarm`
overloads are gone and use the same pattern contract. Per-value TTL (a value that carries its own
expiry) is cache-aside: `getIfPresent` allows loading and `put(PutPolicy.of(Ttl))` / `put(PutPolicy.hardTtl(Duration))`; a per-class TTL
encodes the class in the key prefix and declares one pattern TTL (or uses `@ZetaPut`). The previous
shape carried two lazy `LongSupplier` TTLs on `GetPolicy`, evaluated only when a read created or
rebuilt an entry, so the same key lived under whichever caller won the miss (a concurrent
1-minute and 1-hour read let the SingleFlight leader's policy win while the other silently had no
effect), read fills ignored pattern TTLs that prewarm/refresh used (the same key had two lifetimes
depending on who wrote it), and read declarations needed generic dynamic-TTL/SpEL validation and
per-call evaluation. The failure this closes: a key's lifetime was a property of the reading call
rather than of the key, so cache behavior depended on request timing and could not be predicted or
overridden from pattern configuration. A read-time max age was never offered: it would need a
`writtenAt` field on `CacheEntry` (stored deadlines include subtractive jitter and cannot be
reversed) and would establish a second freshness truth per caller. A `get(key, value)` overload
would treat a caller-precomputed value as a load result: the pre-read stamp is allocated when `get`
starts, so a value computed before a concurrent invalidation would be stamped newer and resurrect
past it; a captured supplier also renews the same stale value under default `SOFT_REFRESH`, and
SingleFlight silently discards every other caller's value. Callers own values through `put` (or
`getIfPresent` + load + `put`); sources that must be loaded belong inside the loader so SingleFlight, the
pre-read stamp and refresh stay valid. Owner: `GetPolicy`, `HotKeyCache`,
`TtlDeclaration`, `CachePlan`, `PlanResolver`, `ZetaCacheInterceptor`, `AnnotatedWarmLoader`,
`WarmGate`, `Zeta`, `DefaultZeta`, `HotContext`.

**The batch read honours the same thread affinity.** `DefaultZeta.getAll` forwards the caller's
`GetPolicy` instance directly to `HotKeyCache.getAll` without rebuilding it (`GetPolicy.create` was
withdrawn), so `callerRunsLoader` and every other knob stay intact. `HotKeyCache` forwards `options`
directly to `fillBatch` and, when `callerRunsLoader` is set, loads each shard sequentially on
the calling thread — keeping the caller's transaction, security context, and MDC — while isolating
loads inside an active read-write transaction instead of storing them. Owner: `DefaultZeta.getAll`,
`HotKeyCache.getAll`.

**A soft-expired hit serves stale on the annotation path.** Because a missing or soft-expired
annotated read hands the body to `get` as a loader, `SOFT_REFRESH` applies: the entry is served while
one background refresh runs behind the caller. The refresh goes through the loader's `reload` entry
point — the interceptor's reflective invocation, never `proceed()` — so the foreground load and the
refresh stay separate even when the executor runs the refresh inline on the calling thread (see
_Annotations_). The fresh-hit probe answers `null` for a soft-expired entry precisely so that this
path is the one that serves it. A call without a loader (`HotKeyCache.peek`) cannot arm that
refresh; it is a raw L1 probe, so it serves whatever value is resident.

**A disabled soft window returns the stale entry instead of refreshing it.** `softTtl = "-1"` is the
declaration a method uses when its body depends on state a background thread does not have — a
transaction, a security context, a `ThreadLocal` — so the stale policy for that plan is
`StalePolicy.RETURN`: the entry is served while it is hard-live, and no load is scheduled. The
decision belongs to the policy, not to the entry: the entry may have been written by another
declaration (`@ZetaPut`, `zeta.put`, a sibling read with a real window, a peer's soft-close), and
`SOFT_REFRESH` would hand _this_ method's loader to the refresher on the next read of that key. The
plan already assumed the weaker guarantee — `CachePlan.Read.of` skips the pre-`get` argument copy
when the window is disabled, because no retained loader can outlive the call — so a refresh armed
through that policy also ran with an argument array the plan had chosen not to snapshot. A
programmatic `GetPolicy` carries no TTL, and any background soft refresh re-arms from the resident's
own stored soft duration inside the bin lock (`CacheEntry.withRefreshed` + `TtlPolicy.softExpireAt`). Owner:
`CachePlan.readPolicy`, `HotKeyCache.readThrough`, `DefaultBackgroundRefresher`.

Unchecked body failures propagate directly and checked exceptions cross the loader boundary wrapped
in `CheckedBodyFailure` (unwrapped intact by `ZetaCacheInterceptor.read`), while an engine-internal
failure fails fast instead of degrading to a silent miss — a wiring fault in the cache engine
should surface, not return "no data" from a source that answered.

Owner: `ZetaCacheInterceptor`, `CacheLoader`, `HotKeyCache.get`.

## Annotation attributes

**No implicit default key: every annotation declares its target explicitly.** There is no encoded
prefix and no implicit default key: with no prefix keeping two methods apart, an omitted key would
let `find(Long id)` and `find(String id)` both address `"42"`, so one method would serve the other's
value as a `ClassCastException` at read time. `@ZetaPut.key()` has no default (a compile error when
omitted); `@ZetaCached` defaults `key` to `""` only so `pattern` can supply a template or exact key
without duplication, rejecting blank `key` + blank `pattern` at startup; `@ZetaInvalidate` requires
exactly one of `key`, `keys`, or `clearPrefix`. When `key` is supplied, it is SpEL evaluated once per call in
`ZetaEvaluationContext` (an `EvaluationContext` implementation with shared reflective delegates,
`#p0`/`#a0`/parameter-name bindings read straight from the invocation arguments (the names come
from the annotation-declaring view, falling back to the most-specific method) and `#root.*`). The
attribute is stripped before compilation, so surrounding whitespace never changes the fast path.
A key whose whole parsed AST is one variable reference — `#pN`, `#aN` or a bare parameter name — is
recognized at resolution and reads `args[N]` directly, and a literal-prefixed scalar key
(`'users:' + #id`, recognized by `CompiledExpression.concatTemplate` for a non-varargs,
non-container parameter) concatenates `prefix + args[N]` directly, skipping SpEL and context
allocation for the two most common key shapes; a text scan cannot do that without misreading `'#p1'`
or `#p01`. A bare parameter name is looked up in the discovered parameter list; a canonical
`#pN`/`#aN` is an index. A varargs tail stays on the SpEL path so its packed and expanded shapes
both survive, and `#root`, `#this` and `#result` keep the expression path. An expression that reads
no invocation state — `T(TenantContext).current()`, `T(java.lang.Math).max(1, 2)`, or a `@bean`
call — is resolved against the resolver's read-only empty context (which carries the same type
locator, bean resolver and converters), so a key of that shape builds no `Root`, `TypedValue` or
`ZetaEvaluationContext` per call; only an expression that references a parameter, `#result`, `#root`
or an implicit root member keeps the phase context, and the root object itself is built only when
the tree reads it. A non-canonical name such as `#p01`, `#accountId` or `#page` is only ever a
variable name, never an index reinterpretation.

**The resolved value is the key: `String` verbatim, any other scalar by `String.valueOf`.** The one
conversion rule (`CachePlan.stringifyKey`) is documented under _Annotations_; what matters here is
the attribute contract it implies. A `String` result is the business key as written, so
`key = "'users:' + #id"` and `key = "#id"` on a caller that prefixes its own ids both land where a
`clearPrefix("users:")` or a `"users:*"` policy pattern expects them. Any other non-null scalar is
rendered by `String.valueOf`, which means `42L` and `Integer 42` share one entry — the accepted
consequence of a flat key space — and a `UUID`, an enum or a `BigDecimal` is addressable by its own
text. A blank or null key is a configuration error on a read, a before-the-body removal, and any
after-the-body removal whose key expression does not reference `#result`; only a
`#result`-referencing after-the-body key may navigate to `null` (for example `#result?.id`) and skip
as a no-op, where the business side effect has already committed. A
container result (array, `Collection`, `Map`) is refused at the call: its `toString` is an identity
hash (`[I@1a2b3c`), so the entry would be unreachable from every later read and every invalidation.
A caller that wants a batch removal declares `keys = "..."`, which expands one element per key
through the same rule. A context-free key expression is folded to its constant at resolution, so a
steady-state hit performs no SpEL at all.

A read resolves its key and TTLs before the body, so `#result` is unavailable to them; declaring it
there is rejected at resolution, not evaluated to `null`. A pre-invocation invalidation has the same
restriction. Detection walks the parsed SpEL AST, so `key = "'#result'"` remains a legal literal key
and a property named `result` is not mistaken for the variable, while a whitespace-padded expression
is still checked. One walk collects the variable set and rejects every assignment or
increment/decrement. An indexer, selection or projection without an explicit receiver applies to
`#root`, so it is dynamic and is never folded as a constant against an empty context. Inside a
selection or projection the condition is evaluated once per element with that element as the active
context object, so a bare property and `#this` there address the element, not the invocation: a
self-warm `unless = "#result.items.?[active].isEmpty()"` is a legal result-only guard rather than a
rejected caller dependency. `#root` and `#pN` remain invocation reads even inside the
element scope, and the selection itself still applies to whatever precedes it. `#result` is
available wherever the expression may resolve after the body: `@ZetaCached.unless`, a `@ZetaPut`
key or TTL that reads it, and an after-the-body `@ZetaInvalidate`. A `@ZetaPut` key that does not
read it resolves before the body; its TTLs are evaluated when the write happens. The post-body context holds the body result in a field with a
bound flag, so a bound `null` is distinguishable from an unbound `#result`, and `lookupVariable`
answers the bound result ahead of the parameter table, so a parameter named `result` is legal and
cannot overwrite it.

The legal variable set is also static when parameter names are available: `#root`, `#this`,
`#result` only where the caller declares it bound, every in-range `#pN`/`#aN` and every parameter
name. When parameter names are unavailable, a named variable is rejected rather than admitted: the
runtime context uses the same array and could only resolve it to `null`, which would silently
disable an `unless` or zero a TTL; the failure names `-parameters` and the `#p0` alternative.
`pN`/`aN` are generated positional bindings: the slot table rejects a parameter name that would
point at a different argument, while a parameter named for its own slot resolves identically.
`root`, `this` and `result` are bound ahead of the table — SpEL's root/active object and the
context's result field — so a parameter with one of those names stays legal, is omitted from the
slot table, and the reserved name never resolves to it. A
misspelled `#reslt` is rejected at resolution instead of evaluating to `null` and silently disabling
an `unless` or zeroing a TTL. A SpEL function call is rejected for the same reason: no functions are
registered, so it could only throw at evaluation time. Assignments and increments/decrements are
rejected outright, so the variable set stays static and no expression can introduce state for a
later phase.

**`${...}` placeholders are resolved once, at plan resolution.** `hardTtl`, `softTtl`, `pattern`,
and `keyPrefix` run through the bean factory's embedded-value resolver while the plan is built, so
property-driven TTLs, pattern literals, and key prefixes follow the same rules as bean
configuration and cost nothing per call. `key` and `unless` are deliberately excluded: they are
SpEL, where `${...}` has no meaning, and rewriting their text would corrupt a legal literal.

**`#root` is an explicit four-property object, not the target bean.** Rooting at the bean would
silently break every property below it, and an expression that fails there resolves a different key
(or throws) than the caller wrote. `ZetaEvaluationContext.Root` exposes `methodName`, `args`,
`target` and `targetClass`; the `Method` object is deliberately absent, because it is an
`AccessibleObject` whose only use inside an expression is reaching reflection. `methodName` and
`args` are hand-written (one derives from `method`, the other returns a defensive copy). SpEL
resolves `#root.x` to `getX()`, so a missing or misnamed accessor fails only at evaluation time, on
the one expression that uses it. `#root.args` is a defensive copy; the empty argument array is
immutable and is returned as-is.

**The root object is built only for an expression that reads it.** `CompiledExpression.AstInspector`
already walks every node to validate variables, so it also records whether the tree names
`#root`/`#this` or accesses an implicit root member; each plan aggregates the flag into `needsRoot`.
A parameter-only or `#result` expression is evaluated with `TypedValue.NULL` as the root
and allocates neither the `Root` nor its `TypedValue`; the context still binds variables and the
result. `bindResult` replaces a copy constructor, so the post-body phase reuses the one context
instead of allocating a second, and the warm loader's result-only context (`forResult`) carries no
root or parameter table. The failure this closes: every SpEL-backed hit allocated three or four
short-lived objects for a root no expression read. Explicit `#root` paths still build it, so the
four-property contract above is unchanged. Owner: `CompiledExpression.AstInspector`,
`CachePlan.needsRoot`, `ZetaEvaluationContext.create` / `bindResult` / `forResult`.

**`unless` is the store veto on both storing verbs.** On `@ZetaCached` it runs inside the loader's
`isCacheable` after the body returned the value; on `@ZetaPut` it runs after the body returned and
before the `put`. Either way it evaluates at most once per load with `#result` bound; a `null`
answer does not veto and any other answer is coerced to a Boolean, while an expression that throws
propagates to the caller: a broken veto is a configuration error, not a silent "store everything".
A malformed expression is rejected at resolution instead.

**TTL attributes are classified at resolution.** Surrounding whitespace is stripped; blank or `0`
inherits the configured default, `permanent` / `off` resolve to `Long.MAX_VALUE` / `-1` where
allowed, human-readable or ISO-8601 durations resolve to milliseconds, and an optionally signed
integer literal (`L` optional) folds to a constant (`-1` disables soft TTL when allowed; negative
constants below `-1` or `-1` on hard TTL fail startup). A `CachePlan.Ttl` constant holds its folded
value directly; a digits-only literal outside the `long` range is a startup
error with its role and method, not a fallback to SpEL (SpEL parses an unsuffixed decimal through
`Integer.parseInt`, so the fallback only produced an obscure parse failure). A context-free numeric
or duration SpEL expression (`60000L`, `60 * 1000`, `T(com.example.Ttl).millisUntilMidnight()`) is
evaluated once at startup on a read and folded into the plan; an expression depending on invocation
state fails resolution on `@ZetaCached` because a read never decides a lifetime per call, so the plan
prebuilds its constant `GetPolicy` and its `TtlDeclaration` (null when both attributes inherit). When
both `@ZetaPut` TTLs are **constant** the plan prebuilds one `PutPolicy`; other writes evaluate at
each write through `Write.policy(context)`. A plain annotated read or write therefore allocates no
policy record per call.
The write side stores a value, so prebuilding a non-constant write TTL there folded the expression
once while the bean was proxied: every later write reused that first answer, a `@ZetaPut` TTL that
should move with the day or with live configuration stayed frozen for the process's lifetime, and a
static method that needed runtime state failed application startup. `CachePlan.Write.of` therefore
prebuilds `prebuiltPolicy` only when `hardTtl.isConstant() && softTtl.isConstant()`, and any
non-constant write TTL goes through `Write.policy(context)` at each write — still without an
evaluation context when the expression needs none. A `@ZetaPut` dynamic TTL is compiled once and
evaluated at each write; a `@ZetaCached` static expression is folded once at plan resolution. On a
write, every TTL is evaluated after the body, once the result is non-null, not vetoed, and the
resolved key is non-null. A malformed expression or an unknown variable fails resolution; a negative
result other than `-1`, a floating-point result, or an inexact `BigInteger`/`BigDecimal` fails
evaluation with the role and method instead of silently becoming the configured default.

**Write attributes.** A `@ZetaPut` key that does not read `#result` resolves before the body runs;
one that reads it resolves after the return — `key = "#result.id"` is the generated-id case. `unless`
always resolves after the body because it decides whether that value is stored. TTLs are evaluated
when the write happens, after the result is non-null, not vetoed, and the resolved key is non-null.
`sync` decides whether the write converges across instances (fire-and-forget value-less invalidation,
TTL-bounded); the default is `true`, matching `PutPolicy.defaults()`, while `sync = false` is local-only. A permanent hard TTL can be
synced (`@ZetaPut(hardTtl = "permanent", sync = true)`): peers receive a value-less `INVALIDATE` and
drop their copy rather than pinning a permanent value shipped over the wire. `@ZetaPut` is repeatable (wrapped in `@ZetaPuts` and flattened into writes executed in declaration order), and a `@ZetaPut` method may
also carry one or more `@ZetaInvalidate` declarations to evict dependent keys or prefixes in the
same call: each write's `condition` gates only that store's key resolution and put, never a
co-declared removal; pre-invocation invalidations run before `proceed()`, the store runs after the
return, and post-body invalidations still run even if the store fails. Every store and removal is
attempted independently; a transient store or after-body invalidation failure is reported through
`ZetaErrorListener` (or logged at WARN by `TaskErrors`) so the committed business result is
returned, while a declaration/configuration rejection still propagates.

**Invalidation attributes.** `beforeInvocation` decides ordering; `immediate` independently skips
active-transaction `afterCommit` deferral (`beforeInvocation = true` implies `immediate = true`,
while `immediate = true` alone keeps post-body ordering); `scope` decides the blast radius
(`LOCAL`, `REMOTE`, `BOTH`). The interceptor maps them to one prebuilt
`InvalidatePolicy(scope, immediate = beforeInvocation || immediate)` per plan: "before the body" and
"after commit" cannot both hold, so a pre-invocation removal must run immediately. The default
after-the-body form resolves a conditional removal after the return: a present `condition` is
evaluated there and, when it passes, gates key resolution. An unconditional removal resolves a key
that does not read `#result` before the body, so a null argument fails before the business side
effect; a key that reads `#result` waits for the return. The pre-invocation form resolves before
the body runs, where `#result` does not exist. A key that reads `#result` is evaluated by SpEL: a
null result is a null
dereference, so a key that must tolerate a nullable return writes `#result?.id` — safe navigation
yields a null key, which is a no-op removal. A non-null result whose selected property is null also
yields a null key and is skipped. An expression that handles null itself
(`#result != null ? #result.id : #fallbackId`) still runs and can remove its fallback key. A key
resolved before the body must not be null: that is a configuration error, because failing then
still precedes the business side effect. The same fail-fast rule applies whenever a removal would
run: a key expression that does not read `#result` throws on a `null` or blank resolved key even
after the body returned and even when gated by a `condition` (a `false` condition skips it as
usual). Only a `#result`-referencing after-the-body target may navigate to `null` and skip as a
no-op; a `keys` collection that is `null` or empty behaves the same way per that target rule.

**`condition` is an admission guard, evaluated in the operation's phase.** A read evaluates it
before the body, so `#result` is unavailable; a false result runs the body without touching the
cache or resolving the key. On a multi-store write each declaration evaluates its own `condition`
before the body and a false result gates only that store, leaving other stores and co-declared
removals to their own guards. An invalidation evaluates it in the same phase as the removal: before
the body when `beforeInvocation = true`, after the return otherwise, where `#result` is the unwrapped
domain value. The rule is what lets `condition = "#id != null"` skip a cache whose default key
rejects a null argument, without weakening the key contract. A `null` result is treated as `false`
and any other result is coerced to a Boolean; a runtime failure propagates to the caller. The
direction is what matters, and it is the opposite of a store veto: a broken guard must not admit a
call the caller meant to bypass, and a broken veto must not store a value the caller meant to
reject. A malformed expression still fails startup. A context-free expression is evaluated without an
invocation context: `CompiledExpression` answers it from the support's empty context rather than the
phase context. Building no context is the optimization, and the read-only empty context keeps it
sound: routing `condition = "true"` through a context overload made SpEL reject a null context, the
fail-closed catch turned that into `false`, and every call silently bypassed the cache.
Owner: `PlanResolver.MethodResolution.compiled`,
`ZetaCacheInterceptor.read`.

**`Optional` is unwrapped at the loader boundary, never stored as a wrapper.** A read loader returns
`Optional.orElse(null)` to the engine, so a hit that produced `Optional.of(user)` and a raw
`User` read of the same key address one domain value; the caller-facing result is always
rewrapped with `Optional.ofNullable(value)`. The previous "an Optional is not wrapped twice" guard
returned the cached inner value directly, so a method returning `Optional<Optional<T>>` produced
the wrong shape on every path; always wrapping preserves the nesting (the loader still unwraps
exactly one layer). `Optional.empty()` is a null result and is never stored. A write unwraps before `unless`, a
result-dependent key and every TTL, so `#result` is the domain object; the original wrapper is
returned to the caller. Without that boundary, a method returning `Optional<User>` stored the
wrapper while a sibling method stored `User`, and the first read through the wrong shape threw
`ClassCastException`; over the sync channel the wrapper also failed `NotSerializableException`.
Owner: `ZetaCacheInterceptor.read`, `ReadLoader.load`, `ReadLoader.reload`.

**Repeated invalidations are one list of exclusive-target removals (standalone or paired with `@ZetaPut`).**
A method may carry several `@ZetaInvalidate` declarations — either alone (`REMOVE`) or alongside
`@ZetaPut` (`WRITE`), never alongside `@ZetaCached` — each with its own target, condition and
policy. A declaration removes by exactly one mutually exclusive target — `key` (single key), `keys`
(array or `Iterable` → `invalidateAll`), or `clearPrefix` (→ `clearPrefix`, the only scoped-bulk form the
annotations expose) — enforced at startup by `PlanResolver.MethodResolution.invalidateOperation`, so
one attribute word always says which removal runs. A
child declaration replaces the inherited set; two unrelated maximal views are one declaration only
when their lists are equal, order included. The earlier set comparison accepted the same
invalidations in opposite orders and then executed whichever list the interface scan reached
first, so swapping the `implements` order changed the removal order without a startup error. Each
operation keeps its own phase — whether its target resolves before the body, and whether its
condition and target wait for the result — resolved once at plan time from the policy's `immediate`
flag and the target's `#result` dependency, so one declaration's skipped condition or empty batch can
neither suppress nor
re-resolve another's removal. Every pre-body target is resolved before the first immediate removal
runs: a later declaration's null argument or bad key used to fail after an earlier prefix had
already been cleared, while the body never executed, and the caller could not tell which removals
had happened. A target resolves itself into one executable removal that carries its own
key or prefix text, so the failure policy receives the value the plan resolved instead of a
substring re-derived from an encoded key; a null or empty target resolved after the body is no work
at all.
A post-body resolution failure on one declaration is collected while the remaining declarations
still run, then rethrown (additional failures suppressed): the body already committed, so one bad
`#result` expression must not leave every other family stale. Pre-body targets keep the
fail-before-the-body rule: they are all resolved before the first immediate removal runs.
`keys` expands an array or `Iterable` into one key per distinct non-null element through the same
`stringifyKey` rule, so a batch delete removes the same per-id entries a single-id read created and a
repeated id is one removal; an empty collection is a no-op, more than 1024 distinct keys fails
instead of iterating an unbounded/lazy source, and a top-level null is a configuration error before
the body and a no-op after it. Replacing the former `(key = "...", eachKey = true)` flag with the
dedicated `keys` attribute eliminates forgotten-`eachKey` mistakes (which previously left `key =
"#ids"` stringifying or needing fragile static element-type heuristics and startup `WARN`s) and maps
1:1 to `invalidate` / `invalidateAll` / `clearPrefix`. `clearPrefix` clears exactly one key prefix
through `clearPrefix`, never the whole table, and the declaration carries no key expression, so it
must not ask an inference helper to read one: the former `allEntries` form passed `null` into a
single-variable probe that dereferenced it, and every `@ZetaInvalidate(allEntries = true)` method
failed bean creation with an NPE. The attribute was renamed because "all entries" read as a table
flush while the implementation only ever swept one family; `clearPrefix` says what is swept and requires
the caller to write it. Owner: `PlanResolver.MethodResolution.invalidateOperation`,
`PlanResolver.Verb`, `CachePlan.Invalidate`, `CachePlan.Invalidate.Operation`,
`ZetaCacheInterceptor.invalidate`.

**A cache-side failure is split by phase and by cause.** A read engine failure propagates: the
loader may already have run, so a fallback cannot safely repeat the body, and a local engine failure
is a wiring bug rather than a source outage. A `put`'s transient failure, and an after-the-body
removal's, is logged at WARN and swallowed, because the business write already committed and an
engine failure must not turn it into a 500. A pre-invocation removal/clear failure is rethrown,
because continuing the body would write with a cache that could not be invalidated and widen the
dirty-read window. Caller/configuration errors are not cache-side failures: an unencodable/negative
dynamic TTL or an invalid scope declaration (`IllegalArgumentException`) is rethrown by
`ZetaCacheInterceptor.store` (the removed policy logged them at WARN and returned, telling the caller
a write succeeded while the facade refused it). An after-body removal splits by cause, not by phase: a
transient engine failure is reported through `ZetaErrorListener` (via `TaskErrors`) and leaves the
committed business result standing, while `IllegalArgumentException` is rethrown exactly as `@ZetaPut`
rethrows it. A declaration that can never run — a `scope = REMOTE` invalidation in a local-only
deployment — used to be logged and skipped, so the caller saw success, the entry stayed stale for its
whole TTL, and `beforeInvocation = true` on the same method threw: one annotation shape had two
contracts for the same configuration error.
Owner: `ZetaCacheInterceptor.write`, `ZetaCacheInterceptor.store`, `CachePlan.Write.Store.policy`,
`ZetaCacheInterceptor.applyInvalidationAfterBody`, `ZetaCacheInterceptor.invalidate`.

**The advisor holds only the plan source, never the facade.** `ZetaCacheAdvisor` extends
`AbstractBeanFactoryPointcutAdvisor` and resolves the advice bean by name when the first advised bean
is proxied; the interceptor bean is lazy. Creating the advisor during BeanPostProcessor registration
therefore does not instantiate `Zeta` or its engine, so those dependencies remain eligible for every
BeanPostProcessor instead of triggering the "not eligible for auto-proxying" warning. The pointcut
still owns startup validation through `PlanResolver`, which is lightweight and depends only on the
bean factory. Owner: `ZetaCacheAdvisor`, `ZetaAnnotationAutoConfiguration`.

**Detection.** An annotated read counts at most once: a fresh hit records one access in `getIfFresh`,
and a miss or soft-expired hit delegates to `get`, which records one access when a value is served
(loaded or degraded stale). A failed load that throws records no access unless it degrades to a
hard-valid stale entry. Only a write takes the write-through broadcast path.

**`null` and exceptions are values on no path.** A `null` result writes no entry and the next
read re-invokes the body; a body exception propagates (unchecked directly, checked unwrapped from
`CheckedBodyFailure`) and stores nothing.

**No cross-call thread-local policy.** Options, the key and the plan are call arguments; the body
runs on the caller thread (`callerRunsLoader`), so a nested cached method cannot observe an outer
method's policy and a method may hop threads without smuggling state. Each evaluation phase that
needs a context builds it from immutable inputs; a write may reuse the pre-body context after the
body returned, a read loader caches the invocation thread's context for the call's phases and
clears it on release, and the phases never overlap. A write or invalidation keeps its resolved key
in a local, so nothing per-call outlives the call. The read loader carries the
immutable inputs plus the one-shot chain, which `load` claims at most once and the foreground read
releases after `get` returns; a caller-runs load completes on the calling thread before that return,
so release cannot clear a chain a first load is still using. A retained refresh loader therefore
carries no advice chain and no evaluation state. No
static or `ThreadLocal` state carries policy across calls; a refresh still goes through
`CacheLoader.reload` (see [Annotations](#annotations)).

Owner: `ZetaCacheInterceptor`, `ZetaEvaluationContext`, `CompiledExpression`, `CachePlan.stringifyKey`,
`SingleFlight`.

## Key policy resolution and background warming

**A key pattern is an exact key, a flat-key template, or a literal prefix — and nothing else is
legal.** `KeyPattern.parse` accepts `"home_banner"` (`EXACT`: `key.equals(literal)`),
`"catalog:{categoryId}:{page}"` / `"users:{id}:profile"` / `"catalog:{0}:{1}"` (`TEMPLATE`:
`L_0 {s_0} L_1 ... {s_{k-1}} L_k` with non-blank leading literal `L_0`, non-empty internal
separators `L_1..L_{k-1}`, and no `*`), and `"users:*"` (`PREFIX`: `key.startsWith("users:")`). A
single-slot trailing-empty template (`"users:{id}"`, `k == 1 && L_1.isEmpty()`) collapses its
`KeyPattern` identity to `PREFIX("users:*")` so YAML `"users:*"`, programmatic `"users:*"`,
`"users:vip:*"` LPM, and child templates (`"users:{id}:profile"`) all interoperate on one rule.
Multi-slot templates canonicalize parameter names to positional skeletons (`"catalog:{0}:{1}"`),
so `"catalog:{categoryId}:{page}"`, `"catalog:{0}:{1}"`, and `"catalog:{}:{}"` share the same
`raw()`, `equals`/`hashCode`, `KeyPolicyView.matchedPattern()`, `shardKey()`, and
`PlanResolver.warmSpecs` key; `KeyPolicyStore.buildOverrides` rejects two YAML keys that parse to
the same `KeyPattern` via `putIfAbsent`. Failure prevented: (1) Glob patterns like `"users:*:profile"` or bare `"*"`
silently matching nothing or everything; (2) parameter renames breaking YAML overrides or two
methods sharing `"catalog:{0}:{1}"` silently overwriting each other; (3) missing leading literals
(`"{0}:{1}"`) or adjacent slots (`"{0}{1}"`) destroying family scoping or creating ambiguous
splits; (4) `indexOf(L_j)` matching inside trailing literal `L_k` — closed by computing
`end = key.length() - L_k.length()` upfront after `minLength`/`startsWith`/`endsWith` and requiring
`(cursor = pos + L_j.length()) < end` inside the loop. Owner: `KeyPattern.parse`,
`KeyPattern.matches`, `KeyPolicyRegistry`, `KeyPolicyStore.buildOverrides`.

**Settlement is exact match, then ordered `nonExactPatterns` (`TEMPLATE` and `PREFIX`), then the
global default — one rule on every plane.** `KeyPolicyStore.resolve` probes an exact-key index first
(O(1)), walks `KeyPattern[] nonExactPatterns` (keeping the `String[] prefixesDesc` fast path when
zero templates exist), then falls back to `defaultPolicy()`. Non-exact patterns sort by
`KeyPattern.PRECEDENCE` (`leadingLiteral.length()` descending → `TEMPLATE` before `PREFIX` →
`totalLiteralLength` descending → `slotCount` descending → `raw()` ascending). Circuit-breaker
sharding (`shardOf`) shares the exact same lookup via `KeyPattern#shardKey()`, returning `literal`
for `EXACT`/`PREFIX` and `raw()` (for example `"catalog:{0}:{1}"`) for `TEMPLATE`. Failure
prevented: two sibling routes under one prefix (for example `catalog:{cat}:{page}` vs
`catalog:featured:{region}`) colliding under `catalog:*`, or a broad `catalog:*` shadowing a
narrower template with no error anywhere. Owner: `KeyPolicyStore.resolve`,
`KeyPolicyStore.defaultPolicy`, `CircuitBreakerRegistry`.

**Each dimension has its own precedence — YAML override, then the Java registration, then the
nearest parent prefix/template, then the global default — and freeze resolves parents in tier
order.** The dimensions are the prewarm trigger, the keep-warm trigger, the loader and the static
TTL; a declaration that answers one leaves the others to inherit. Ranking per dimension lets a
deployment stop prewarming a pattern in YAML without losing the loader Java registered for it, and
expanding inheritance once in tier order (`KeyPolicyStore.computeAll`: Tier 0 `PREFIX` → Tier 1
`TEMPLATE` → Tier 2 `EXACT`, ordered by `KeyPattern.PARENTS_FIRST`, where `EXACT` picks the first
matching parent in `KeyPattern.PRECEDENCE` order) keeps the hot path a single allocation-free
lookup. All three shapes feed the
snapshot's `activeKeepWarm` and `activeLocalPrewarm` aggregates, and YAML overrides accept `EXACT`
keys (including an exact override under a template like `"catalog:42:1": prewarm: OFF`), `TEMPLATE`
keys, `PREFIX` keys, and fallback-loader patterns. Failure it prevents: (1) a YAML
`"users:vip:*": prewarm: OFF` or `"catalog:{0}:{1}": prewarm: OFF` that declares nothing else
losing its loader and failing at freeze; (2) aggregating only prefix patterns leaving an exact-only
or template-only deployment with `activeKeepWarm == false`, short-circuiting `resolveForKeepWarm`
to `null`; (3) checking only `declaredPrefixes` rejecting YAML overrides targeting a registered
exact or template pattern as "unknown pattern"; (4) tying equal literals in `PARENTS_FIRST` making
exact `"users:"` or template `"catalog:{0}:{1}"` inheritance order-dependent. Owner:
`KeyPolicyStore.validateAndFreeze`, `KeyPolicyStore.longestPrefixParent`,
`KeyPolicyStore.firstMatchingParent`, `KeyPolicyStore.liveTtl`
(identity fast path when `liveDefault == frozenDefault`).

**`resolveForKeepWarm` runs the whole lookup before it judges the trigger.** With
`"users:*": keepWarm: ANY` and `"users:vip:*": keepWarm: OFF`, scanning only the keep-warm-active
prefixes finds `"users:*"` and renews `users:vip:1`: the operator's per-family opt-out silently
fails for exactly the keys it names. The call therefore resolves the key through the full
longest-prefix rule and then asks `isKeepWarmActive` of the winner, answering `null` when the winner
says no. The one shortcut that stays is sound in the other direction: when nothing in the snapshot
keeps warm at all (`activeKeepWarm` false), no answer can be yes, so it returns `null` without a
lookup. The shipped shape could scan only the active prefixes because encoded prefixes were
mutually exclusive — a key belonged to at most one of them, so no inactive child could shadow an
active parent. Flat prefixes nest, which turns that scan from a filter into a leak. Owner:
`KeyPolicyStore.resolveForKeepWarm`, `KeyPolicyStore.resolve`.

**An enabled trigger needs a loader.** Global prewarm and
keep-warm default to `OFF`, and registering a loader does not opt a pattern into spending background
loads: `prewarm`, `keepWarm` and `softTtl` are independent, so a soft-TTL edit can never switch
renewal on. Freeze rejects a pattern that enables either trigger without a loader (its own,
inherited, the deployment-wide fallback or an annotated `pattern` loader), naming the pattern
and the source of the declaration. YAML may change the activation of a pattern the
application registered (exact, template, or prefix), one a wider declared prefix/template covers, or one the fallback
loader serves; it never declares a loader or a TTL, and an override naming a pattern nothing
declares fails startup, because an emergency stop must not be silently swallowed by a typo. Owner:
`KeyPolicyStore.validateAndFreeze`, `Ttl`.

**Opt-in `zeta.warm.prewarm-jitter` disperses fleet-wide origin loads on cluster-triggered prewarms.**
Worker-side replay pacing (`50 keys/s`) still fans each single key out to every connected App pod
simultaneously (e.g., 200 pods × 50 keys/s = 10k DB QPS spike), and raising `zeta.decision.jitter`
delays `HeatDirectory.grant` and `HeatListener.onHot`. `zeta.warm.prewarm-jitter` (`Duration`,
default `0s`, max `30s`) delays only cluster-triggered `WarmGate.prewarm` calls on `zetaScheduler`
(always present even when `KeepWarm` is disabled) with zero overhead or allocation when `0s`. Both
the 4-arg and 6-arg `WarmGate.prewarm` overloads share one cheapest-first admission sequence
(`DISABLED` → `NO_LOADER` → `prewarm == OFF` → `ALREADY_RESIDENT` → `heatView.matches`) executed
_before_ drawing jitter — avoiding a second `policies.resolve(key)` when `delayMs == 0` — and
re-run the exact same gates when `scheduleDelayedPrewarm`'s task fires so origin loads are skipped
if a real read or `COOL` arrived mid-jitter. On shutdown, catching `RejectedExecutionException`
returns the cached `WarmOutcome.SATURATED.stage()` or `DISABLED.stage()` without allocating a
future, and `DelayedPrewarmFuture.cancel` cancels the scheduled task if the caller cancels the
stage. Failures prevented: synchronized M-pod origin spikes during predictive replay or flash
crowds, flooding `zetaScheduler` with 0–30 s delayed no-op tasks for `OFF`/`NO_LOADER` hot keys,
gate-order drift when resident, hanging prewarm stages on shutdown, and wasted loads after a key
became resident or cooled mid-jitter. Previous shape: the 6-arg overload checked only
`isWarmEnabled()` and `hasLiveEntry(key)` before scheduling, deferring `NO_LOADER` and
`prewarm == OFF` until the delayed task fired. Owner: `ZetaWarmProperties`, `WarmGate`,
`DefaultHeatContextFactory`, `ZetaClusterAutoConfiguration`.

**The frozen snapshot is one immutable value, and the diagnostic view reads the same one.**
`validateAndFreeze()` publishes the resolved policies, the default and the keep-warm aggregates
together, so a reader cannot pair a new map with an old aggregate. Before it, every decision asked
three concurrent maps and allocated a temporary policy pair; after it, `resolve` is one exact probe,
one longest-first scan and one field read with no allocation per call, and `defaultPolicy()` answers
from the same snapshot so the view and the data plane cannot disagree about "no declaration". A
registration after the freeze throws rather than being dropped: the owner would believe a pattern is
warmed while the published snapshot never contained it. The view names both string forms —
`resolve(key)`, `resolvePattern(pattern)`, `defaultPolicy()` — because the shipped pair
`resolve(String)`/`resolveNamespace(String)` read as interchangeable while accepting different
domains, and `resolve("users")` is a well-formed bare key, so a namespace parser answered `null` and
the registry returned the global default: an operator diagnosing a namespace that declared 30s and
`CLUSTER` saw 5 minutes and `OFF`, with no exception and no log line. Owner:
`KeyPolicyStore.validateAndFreeze`, `KeyPolicyStore.assertNotFrozen`, `KeyPolicyView`.

**One pattern declares at most one loader and one static TTL, and `ZetaKeyPolicyConfigurer` is the one
programmatic entry.** A second loader for a pattern is a second owner, not a merge: whichever
declaration won would be invisible at call time. Repeated identical declarations are idempotent and a
conflicting pair throws at registration with the pattern in the message.
`KeyPolicyRegistry.pattern("users:*", rule -> ...)` passes a scoped `KeyRegistration` (`prewarm`,
`keepWarm`, `warm`, `disableWarm`, `ttl`, `ttl(Duration)`, `ttl(Duration, Duration)`,
`ttlPermanent`, `ttlPermanent(Duration)`, `hardTtl`, `hardTtlPermanent`, `softTtl`,
`disableSoftTtl`, `loader(CacheLoader<?>)`, `loader(Supplier<?>)`, `suffixLoader(CacheLoader<?>)`,
`suffixLoader(parser, loader)`, `batchLoader(BatchCacheLoader<?>)`,
`suffixBatchLoader(BatchCacheLoader<?>)`, `suffixBatchLoader(parser, loader)`,
`templateLoader(Class<A>, Function)`, `templateLoader(Class<A>, Class<B>, BiFunction)`,
`templateLoader(List<Class<?>>, Function<Object[], ?>)`, `decodedLoader(KeyDecoder, Function)`)
into the configuring lambda, publishes on normal exit, and seals the builder in `finally` so escaped
references cannot mutate afterward. Because `CacheLoader` and `BatchCacheLoader` are
`@FunctionalInterface`s, plain lambdas, method references, and full loaders bind through one seam;
`suffixLoader`/`suffixBatchLoader` strip a `PREFIX` pattern's literal prefix, `templateLoader`
reuses `KeyTemplate`'s startup ambiguity proof and canonical decoding (for 1-arg `PREFIX`/`TEMPLATE`,
2-arg `TEMPLATE`, and 3+-arg `List<Class<?>>` `TEMPLATE` without adding a `TriFunction` type), and
`decodedLoader` hands arbitrary splitting to a `KeyDecoder`.
Implicit `@Bean CacheLoader<Object>` auto-wiring (`deploymentLoader` / `clusterLoader`) is
gone: any unrelated `CacheLoader` bean in the Spring context previously hijacked peer `REFRESH` and
cold fallback loads (or made `ObjectProvider` resolution ambiguous); deployment-wide fallback loading
must be declared explicitly via `KeyPolicyRegistry.fallbackLoader(CacheLoader<?>)`. Prewarm,
keep-warm, `zeta.refresh(key)`, and peer `REFRESH` all resolve the same loader.
Owner: `KeyPolicyStore.registerProgrammaticPattern`, `ZetaKeyPolicyConfigurer`, `KeyPolicyRegistry`,
`DefaultKeyPolicyRegistry`.

**`@ZetaCached.pattern` unifies forward formatting, reverse decoding, and routing through `KeyTemplate` or `KeyDecoder`.**
`@ZetaCached` accepts four legal combinations (all others fail startup, and SpEL `pattern`
auto-derivation is gone): (1) foreground-only (`key`, optional `keyPrefix`, no `pattern`, no
`decoder`, `INHERIT` triggers); (2) unified template/exact (`pattern` alone with `key = ""`,
`keyPrefix = ""`, `decoder = KeyDecoder.None.class` — one declaration derives a zero-SpEL formatter,
a proven Meet-in-the-Middle reverse decoder, and the routing `KeyPattern`); (3) template forward +
custom `KeyDecoder` (`pattern` + `decoder`, `key = ""` — zero-SpEL forward formatting without the
automatic reverse injectivity check); and (4) SpEL forward + `KeyDecoder` (`key`, `pattern` as
`PREFIX` or anonymous `TEMPLATE` routing, `decoder`). Async return types (`CompletionStage`/`Mono`)
and `#root`/`@bean` in `condition` are rejected on warmed methods, while pure parameter-only
`condition` expressions evaluate against decoded `args[]` in `AnnotatedLoader.load` (returning
`null` at `DEBUG` when `false`).

**Meet-in-the-Middle anchor-character decoding replaces `probeValues` and `requireInvertibleKey`.**
Previous shape: auto-reversal was restricted to 0-argument exact keys or 1-scalar-parameter prefix
keys; `PlanResolver` evaluated the SpEL key against 1–2 samples from
`AnnotatedWarmLoader.probeValues`, and `AnnotatedWarmLoader.decode` stripped the literal prefix and
parsed the remaining suffix. That shape could not warm multi-parameter methods like
`CatalogService.listProducts(Long categoryId, int page)`, did not catch delimiter collisions
(`LocalTime` emitting 1 or 2 colons so `(12:30:01, 2:03)` and `(12:30, 1:02:03)` collide on
`12:30:01:02:03`, negative numbers with `"-"`, `BigDecimal` with `"."`/`"+"`/`"E"`, `Enum`
constants containing `"_"`), and let swapped same-type SpEL args pass identical single-slot probes.
`KeyTemplate` (backed by its nested package-private `KeyTemplate.ScalarCodec` profiles with 128-bit
ASCII masks for 17 JDK scalars — direct canonical decoders for `String`/`Character`/`Boolean`/`Enum`
and wrapped round-trip parsers for the other 14 — plus prebuilt enum lookup maps; `ParameterBindings.templateSlotOf` lets
named slots resolve `root`/`this`/`result` parameters without colliding with SpEL aliases) proves
unambiguity at startup without backtracking: from the left
(`left = 0`), a slot steps past a fixed width (`UUID` = 36, `char` = 1 — safe even over `"-"` or
`":"`) or the smallest anchor index `q` where `sep[q] ∉ Σ(codec)` (`indexOf(c, cursor) - q` +
`regionMatches`); from the right (`right = k - 1`), it mirrors with `lastIndexOf(c, end - 1) - r`.
The template is proven bijective iff `left == right`, allowing at most one unbounded `String` (or
one interior delimiter-overlapping slot where the left and right scans meet) in any position
(first, middle, or last). Forward formatting rejects
`null`, containers on non-final types, and blank values (allowing `' '` for `char`/`Character`); reverse decoding enforces
`slice.length() == 36` for `UUID`, `!slice.isBlank()` for `String`, and canonical
`String.valueOf(decoded).equals(slice)` on every slot (rejecting `"01"`, `"+1"`, `"-0"`,
Arabic-Indic digits, uppercase/short `UUID`, `" 1.0 "`, `"1.0d"`, `"PT60S"`, and `"12:00:00"`).
Failure prevented: silent cross-slot corruption on colliding delimiters, forward/reverse drift
between `key` SpEL and `pattern`, and ghost entries minted by non-canonical spellings.

**`KeyDecoder` resolves lazily in `AnnotatedWarmLoader.bindAll()`, never during proxying.**
`PlanResolver` rejects only the raw `KeyDecoder.class` interface and invalid attribute combinations;
`AnnotatedWarmLoader` looks up beans via `getBeanNamesForType(decoderClass, false, true)` (catching
`@Lazy`/proxy/interface beans without triggering early initialization or circular dependencies
during `BeanPostProcessor` proxying), requires uniqueness (falling back to a concrete non-inner
class no-arg constructor when 0 beans exist), treats `decode(key) == null` as a clean miss (`DEBUG`
log, never tripping the circuit breaker), and throws `IllegalStateException` on wrong arity, `null`
for a primitive, or non-assignable element types (checked against `ResolvableType`-resolved
parameter types). `PlanResolver.warmSpecs` is keyed by canonical `KeyPattern`, deduplicating
interface/implementation pairs via `sameWarmDeclaration` and publishing atomically with rollback.
Owner: `PlanResolver`, `AnnotatedWarmLoader`, `WarmLoaderBinder`, `ZetaCached`, `KeyTemplate`,
`KeyDecoder`.

**One warm startup order.** `ZetaAutoConfiguration.zetaPolicyFinalizer` runs the configurers,
invokes `WarmLoaderBinder` beans (including `AnnotatedWarmLoader`), freezes the policy store,
resolves `SubscriptionTracker` (`wireSubscriptionTracker`, installing key/prefix/unbounded
observers on `HotKeyCache`, `AccessCounter`, and `PlanResolver`), and only then attaches `KeepWarm`
to the cache, access counter and detector. Two independent
`SmartInitializingSingleton` beans previously ran in registration order, so the renewal scheduler
could observe the store before the freeze and a task armed against an unfrozen policy could be
cancelled by the first resolution after it. One initializer makes the order a property of the code
instead of a bean-definition detail, and it is the same reason the downlink planes open from a
lifecycle callback (see [Transport](transport-and-reporting.md#transport)): nothing may consume a policy before the freeze. Owner:
`ZetaAutoConfiguration.zetaPolicyFinalizer`, `KeyPolicyStore`.

**What the shipped shape did.** A physical key was `<length>:<name>[<body>]`: `CacheKeysPolicy`
parsed the length-prefixed name and the body marker, and the policy table was keyed by the resulting
physical prefix. Encoding a namespace made its letter set reserved (`:` and U+0000 could not appear
in a name), made two namespaces prefix-free — which is what let a keep-warm fast path scan only
active prefixes and what made the wider-prefix watermark merge a defensive branch — and made every
annotation declaration publish a `Ttl` plus two triggers through `NamespacePolicyRegistry`
at plan time. All of it is withdrawn together: with the encoding went the parser, the reserved
alphabet, the prefix-free assumption and the annotation contract, and each of those assumptions is
recorded as the failure it produced beside the mechanism that replaced it. The envelope's own
justification is recorded once under [Ruled out](ruled-out.md).

Owner: `KeyPattern`, `KeyPolicyRegistry`, `KeyPolicyStore`, `ResolvedKeyPolicy`, `KeyPolicyView`, `Ttl`,
`ZetaKeyPolicyConfigurer`, `ZetaAutoConfiguration.zetaPolicyFinalizer`, `KeepWarm`,
`CircuitBreakerRegistry`.

**Keep-warm renewals disperse backward with one-sided jitter.** `KeepWarm.planRenewal` preserves a
safety lead `lead = max(leadFloor, min(leadMax, window / 8))` (where `leadMax = min(30s, window / 4)`
and `leadFloor = min(1s, leadMax)`) and then subtracts a uniform random offset in
`[0, min(floor(window * keepWarmJitter), max(0, window - lead - 200ms))]` (controlled by
`zeta.warm.keep-warm-jitter`, default `0.15`, validated finite in `[0.0, 0.5]`; clamped to at least
`200ms`, with `0.0` disabling jitter deterministically). Failure prevented: a simultaneous DB refresh
spike when many hot keys share the same TTL or receive the same `HOT` broadcast burst and plan
identical renewal instants right at `window - lead`. Owner: `KeepWarm.planRenewal`,
`ZetaWarmProperties`.

**`HotContext` prewarm uses pattern contracts, and the combinator reports its arming.** Explicit-duration
and raw-`long` `prewarm` forms were removed so every prewarm stores under the key's pattern
`Ttl` (three `prewarm` overloads remain: `prewarm()`, `prewarm(CacheLoader)`, and
`prewarm(Supplier)`). `prewarmAndArmKeepWarm()` returned a `CompletionStage<WarmOutcome>` that could
not say whether the renewal was armed — the load can succeed while arming is refused (trigger, warm
switch, budget, no scheduler) — so its Javadoc had to disclaim the limitation and a handler had to
re-derive the gates. It now answers `HotContext.WarmArmOutcome(outcome, keepWarmArmed)`. Owner:
`HotContext`, `DefaultHeatContextFactory`, `HotContext.WarmArmOutcome`.
