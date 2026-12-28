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

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.annotation.PlanResolver.InvocableMethod;
import io.github.hyshmily.zeta.annotation.PlanResolver.WarmSpec;
import io.github.hyshmily.zeta.annotation.support.CompiledExpression;
import io.github.hyshmily.zeta.annotation.support.ParameterBindings;
import io.github.hyshmily.zeta.annotation.support.ZetaEvaluationContext;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.WarmLoaderBinder;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.aopalliance.aop.Advice;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.Advisor;
import org.springframework.aop.IntroductionAdvisor;
import org.springframework.aop.Pointcut;
import org.springframework.aop.PointcutAdvisor;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.util.ClassUtils;

/**
 * Binds every {@code @ZetaCached(pattern = ...)} method as its pattern's background loader.
 *
 * <p><b>Declared, not inferred.</b> The plan layer already refused every declaration it could not
 * invert — the method's arity, its argument type and the key's own text were probed while the bean
 * was proxied (see {@link PlanResolver}). What is left for this binder is instance work: pair each
 * specification with the proxied bean that owns it, obtain a reflective handle on the unwrapped
 * target, and register the loader before the registry freezes.
 *
 * <p><b>The load runs outside the caller's advice chain.</b> It invokes the method reflectively on
 * the unwrapped target, so a transaction or method-security advice on the method is not part of that
 * call; when only the proxy exposes the annotated view (a repository or a scoped proxy), the call
 * re-enters the whole chain with no caller state. The plan refuses the guards that would make this
 * observable ({@code condition}, and an {@code unless} that reads invocation arguments or
 * {@code #root}), and every advisor the load cannot honor is named at startup instead of being
 * silently skipped.
 */
@Internal
@Slf4j
public final class AnnotatedWarmLoader implements WarmLoaderBinder {

  private record ScalarCodec(Object[] probes, Function<String, @Nullable Object> parser) {}

  /** Single source of truth for reversible scalar types: probe values and canonical parser. */
  private static final Map<Class<?>, ScalarCodec> SCALAR_CODECS = Map.ofEntries(
    Map.entry(String.class, new ScalarCodec(new Object[] { "zeta-warm-probe", " Zeta_Warm_Probe_2 " }, s -> s)),
    Map.entry(Character.class, new ScalarCodec(new Object[] { 'x', 'Z' }, s -> s.length() == 1 ? s.charAt(0) : null)),
    Map.entry(
      Boolean.class,
      new ScalarCodec(new Object[] { Boolean.TRUE, Boolean.FALSE }, s -> {
        boolean isBoolean = "true".equals(s) || "false".equals(s);
        return isBoolean ? Boolean.valueOf(s) : null;
      })
    ),
    Map.entry(Byte.class, new ScalarCodec(new Object[] { (byte) 7, (byte) -11 }, Byte::valueOf)),
    Map.entry(Short.class, new ScalarCodec(new Object[] { (short) 7, (short) -11 }, Short::valueOf)),
    Map.entry(Integer.class, new ScalarCodec(new Object[] { 7, -11 }, Integer::valueOf)),
    Map.entry(Long.class, new ScalarCodec(new Object[] { 7L, -11L }, Long::valueOf)),
    Map.entry(Float.class, new ScalarCodec(new Object[] { 7.5f, -11.25f }, Float::valueOf)),
    Map.entry(Double.class, new ScalarCodec(new Object[] { 7.5d, -11.25d }, Double::valueOf)),
    Map.entry(
      BigInteger.class,
      new ScalarCodec(new Object[] { BigInteger.valueOf(7), BigInteger.valueOf(-11) }, BigInteger::new)
    ),
    Map.entry(
      BigDecimal.class,
      new ScalarCodec(new Object[] { new BigDecimal("7.5"), new BigDecimal("-11.25") }, BigDecimal::new)
    ),
    Map.entry(
      UUID.class,
      new ScalarCodec(
        new Object[] {
          UUID.fromString("00000000-0000-0000-0000-000000000007"),
          UUID.fromString("12345678-9abc-def0-1234-56789abcdef0"),
        },
        UUID::fromString
      )
    ),
    Map.entry(
      LocalDate.class,
      new ScalarCodec(new Object[] { LocalDate.of(2000, 1, 1), LocalDate.of(2026, 12, 31) }, LocalDate::parse)
    ),
    Map.entry(
      LocalTime.class,
      new ScalarCodec(new Object[] { LocalTime.of(12, 0), LocalTime.of(23, 59, 59) }, LocalTime::parse)
    ),
    Map.entry(
      LocalDateTime.class,
      new ScalarCodec(
        new Object[] { LocalDateTime.of(2000, 1, 1, 12, 0), LocalDateTime.of(2026, 12, 31, 23, 59, 59) },
        LocalDateTime::parse
      )
    ),
    Map.entry(
      Instant.class,
      new ScalarCodec(
        new Object[] { Instant.parse("2000-01-01T12:00:00Z"), Instant.parse("2026-12-31T23:59:59Z") },
        Instant::parse
      )
    ),
    Map.entry(
      Duration.class,
      new ScalarCodec(new Object[] { Duration.ofSeconds(7), Duration.ofMinutes(11) }, Duration::parse)
    )
  );

  /**
   * Advice that neither reads caller state nor changes the value a load produces. Naming it would
   * bury the advisors that matter: {@code ExposeInvocationInterceptor} sits on every proxy an
   * AspectJ creator builds, and a repository proxy always carries its query executor.
   */
  private static final Set<String> PLUMBING = Set.of(
    "org.springframework.aop.interceptor.ExposeInvocationInterceptor",
    "org.springframework.cache.interceptor.CacheInterceptor",
    "org.springframework.dao.support.PersistenceExceptionTranslationInterceptor",
    "org.springframework.data.repository.core.support.QueryExecutorMethodInterceptor"
  );

  private final PlanResolver resolver;
  private final KeyPolicyRegistry policies;
  private final ListableBeanFactory beanFactory;

  /**
   * Creates a binder for self-warming {@code @ZetaCached} methods.
   *
   * @param beanFactory the Spring bean factory used to look up target beans
   * @param resolver    the plan resolver supplying the collected warm specifications
   * @param policies    the policy registry where background loaders are registered
   */
  public AnnotatedWarmLoader(ListableBeanFactory beanFactory, PlanResolver resolver, KeyPolicyRegistry policies) {
    this.resolver = resolver;
    this.beanFactory = beanFactory;
    this.policies = policies;
  }

  /**
   * Resolves the target bean for every collected {@link WarmSpec} and registers its background
   * cache loader under the specification's pattern.
   */
  @Override
  public void bindAll() {
    AdvisedBeans advised = new AdvisedBeans();
    for (WarmSpec spec : resolver.warmSpecs()) {
      bind(spec, advised);
    }
  }

  /**
   * Unwraps the target bean for one warm specification and registers its {@link CacheLoader}.
   *
   * @param spec    the validated warm specification to bind
   * @param advised the proxy beans discovered during this {@link #bindAll()} pass
   * @throws IllegalStateException if the target bean cannot be uniquely resolved or unwrapped
   */
  private void bind(WarmSpec spec, AdvisedBeans advised) {
    Object bean = findBean(spec, advised);
    ProxySupport.Chain chain = ProxySupport.chain(bean, spec.plan().specific());
    Object target = chain.target();

    Class<?> targetClass = ProxySupport.targetClass(target, spec.plan().specific().getDeclaringClass());
    warnUnhonouredAdvice(spec, target, targetClass, chain);
    InvocableMethod invocable = resolver.targetMethod(spec.plan().specific(), target);
    register(spec, new AnnotatedLoader(spec, target, invocable, resolver));
  }

  /**
   * Registers one pattern through the fluent {@link KeyPolicyRegistry#pattern(String,
   * java.util.function.Consumer)} API: the reflective loader, the annotation's static TTL
   * declaration when present, and any declared (non-{@link WarmTrigger#INHERIT}) prewarm/keep-warm
   * trigger.
   *
   * <p>{@link WarmTrigger#INHERIT} leaves the trigger unregistered so it falls through to
   * {@code ZetaKeyPolicyConfigurer}, {@code zeta.warm.overrides}, or the global default, whereas
   * {@link WarmTrigger#OFF} explicitly registers {@link io.github.hyshmily.zeta.policy.HeatTrigger#OFF}. A declared TTL side is
   * registered alone (never forcing the undeclared side), so an annotation that sets only
   * {@code hardTtl} still inherits the soft window from a wider pattern or the global default.
   *
   * @param spec   the validated warm specification
   * @param loader the reflective background loader to bind
   */
  private void register(WarmSpec spec, CacheLoader<Object> loader) {
    policies.pattern(spec.pattern().raw(), registration -> {
      registration.loader(loader);
      declareTtl(registration, spec.plan().fillTtl());
      if (spec.prewarm() != null) {
        registration.prewarm(spec.prewarm());
      }
      if (spec.keepWarm() != null) {
        registration.keepWarm(spec.keepWarm());
      }
    });
  }

  /**
   * Declares each side of the annotation's static TTL only when that side was actually written
   * ({@code hardTtlMs > 0} or {@code softTtlMs != 0}); an undeclared ({@code 0}) side keeps
   * inheriting from wider patterns and global defaults like {@code zeta.cache.hard-ttl}.
   */
  private static void declareTtl(KeyPolicyRegistry.KeyRegistration registration, @Nullable TtlDeclaration ttl) {
    if (ttl == null) {
      return;
    }
    if (ttl.hardTtlMs() > 0L) {
      if (ttl.hardTtlMs() == Long.MAX_VALUE) {
        registration.hardTtlPermanent();
      } else {
        registration.hardTtl(Duration.ofMillis(ttl.hardTtlMs()));
      }
    }
    if (ttl.softTtlMs() > 0L) {
      registration.softTtl(Duration.ofMillis(ttl.softTtlMs()));
    } else if (ttl.softTtlMs() < 0L) {
      registration.disableSoftTtl();
    }
  }

  /**
   * Logs every advisor the background load cannot run under.
   *
   * <p>The load invokes the unwrapped target reflectively, so an advisor above that target is absent
   * from the call; when only the proxy exposes the annotated view (a repository or a scoped proxy),
   * the call re-enters the whole chain with no caller state. Both outcomes leave the foreground call
   * untouched, so this is a warning rather than a rejection: a read-only transaction or a class-level
   * guard is an ordinary shape that still loads the right value. Advice the framework cannot prove
   * harmless is named here instead of being classified, apart from the plumbing in {@link #PLUMBING}.
   *
   * @param spec        the warm specification being bound
   * @param target      the invocation target the load will use
   * @param targetClass the business class the load reports, against which the advisors' class
   *                    filters are evaluated
   * @param chain       the bean's target and the advice layers above it
   */
  private static void warnUnhonouredAdvice(
    WarmSpec spec,
    Object target,
    Class<?> targetClass,
    ProxySupport.Chain chain
  ) {
    List<String> bypassed = new ArrayList<>(2);
    for (Advised layer : chain.layers()) {
      for (Advisor advisor : layer.getAdvisors()) {
        String advice = adviceName(advisor);
        if (advice != null && matches(spec.plan().specific(), advisor, targetClass) && !bypassed.contains(advice)) {
          bypassed.add(advice);
        }
      }
    }
    if (bypassed.isEmpty()) {
      return;
    }
    log.warn(
      "@ZetaCached(pattern = \"{}\") on {} binds a background load that {}. These advisors cannot run for it " +
        "as they do for a caller: {}. The foreground call keeps them; register the loader with a ZetaKeyPolicyConfigurer " +
        "if the body depends on one.",
      spec.pattern().raw(),
      spec.plan().specific(),
      ProxySupport.isProxy(target) ? "re-enters the proxy with no caller state" : "runs on the unwrapped target",
      bypassed
    );
  }

  /**
   * Returns the advice class that would be recorded for one advisor, or {@code null} to ignore it.
   *
   * @param advisor the advisor on the proxy chain
   * @return the advice class name, the advisor class name when the advice cannot be resolved, or
   *         {@code null} for the cache advice itself and for AOP plumbing
   */
  private static @Nullable String adviceName(Advisor advisor) {
    Advice advice;
    try {
      advice = advisor.getAdvice();
    } catch (RuntimeException unresolved) {
      return advisor.getClass().getName();
    }
    if (advice instanceof ZetaCacheInterceptor) {
      return null;
    }
    String name = advice.getClass().getName();
    return PLUMBING.contains(name) ? null : name;
  }

  /**
   * Returns whether {@code advisor} applies to {@code method}. A runtime matcher counts as a match
   * because the arguments are unavailable here, and a pointcut that cannot be evaluated is treated
   * as matching so the warning never hides an advisor.
   *
   * @param method      the warmed method
   * @param advisor     the advisor on the proxy chain
   * @param targetClass the authoritative user class of the proxy
   * @return {@code true} if the advisor intercepts the warmed method
   */
  private static boolean matches(Method method, Advisor advisor, Class<?> targetClass) {
    if (!(advisor instanceof PointcutAdvisor pointcutAdvisor)) {
      return !(advisor instanceof IntroductionAdvisor);
    }
    try {
      Pointcut pointcut = pointcutAdvisor.getPointcut();
      return pointcut.getClassFilter().matches(targetClass) && pointcut.getMethodMatcher().matches(method, targetClass);
    } catch (RuntimeException unevaluable) {
      return true;
    }
  }

  /**
   * Locates the single Spring bean matching the specification's scanned bean class. A JDK proxy
   * exposes only business interfaces, so a bean whose plan was scanned for the implementation is
   * matched by its proxy's ultimate target class. A non-instantiated {@code @Lazy} singleton is
   * skipped instead of being forced into existence, and an exact target-class match wins over an
   * inherited one when parent and child beans coexist.
   *
   * @param spec    the warm specification
   * @param advised the proxy beans discovered during this {@link #bindAll()} pass
   * @return the unique matching bean instance
   * @throws IllegalStateException if zero or multiple beans match {@link WarmSpec#beanClass()}
   */
  private Object findBean(WarmSpec spec, AdvisedBeans advised) {
    Class<?> expected = spec.beanClass();
    String[] names = beanFactory.getBeanNamesForType(expected, false, false);
    if (expected.isInterface()) {
      List<String> instantiated = new ArrayList<>(names.length);
      for (String name : names) {
        if (!isUninstantiatedLazy(name)) {
          instantiated.add(name);
        }
      }
      if (instantiated.isEmpty()) {
        instantiated = singletonsOfType(expected);
      }
      if (instantiated.size() == 1) {
        return beanFactory.getBean(instantiated.get(0));
      }
      throw instantiated.isEmpty() ? noBean(spec) : multipleBeans(spec, instantiated);
    }

    BeanMatches matches = new BeanMatches(expected);
    Set<String> visited = new HashSet<>(CollectionSizing.capacity(names.length + 1));
    for (String name : names) {
      visited.add(name);
      if (isUninstantiatedLazy(name)) {
        continue;
      }
      matches.record(name, beanFactory.getBean(name));
    }
    if (!matches.exactMatched()) {
      // A proxy that does not advertise the scanned class -- a JDK proxy exposing only business
      // interfaces, or a bean whose declared type is a supertype -- is only identifiable from the
      // target class its proxy reports.
      for (NamedBean entry : advised.all()) {
        if (!visited.contains(entry.name())) {
          matches.record(entry.name(), entry.bean());
        }
      }
    }
    return matches.resolve(spec);
  }

  /**
   * Bean names whose already-created singleton is assignable to {@code expected}.
   *
   * <p>{@link ListableBeanFactory#getBeanNamesForType} answers from bean definitions, so a factory
   * method declared to return a parent interface hides an instance that implements the child view the
   * plan was scanned for — and the child is exactly what a self-warming interface plan asks for. The
   * singleton registry is the only place that knows an instance's real type, and binding runs after
   * every non-lazy singleton exists.
   *
   * @param expected the scanned interface the loader must be bound to
   * @return the matching singleton bean names, in registry order
   */
  private List<String> singletonsOfType(Class<?> expected) {
    if (!(beanFactory instanceof ConfigurableBeanFactory configurable)) {
      return List.of();
    }
    List<String> names = new ArrayList<>(2);
    for (String name : configurable.getSingletonNames()) {
      if (expected.isInstance(configurable.getSingleton(name))) {
        names.add(name);
      }
    }
    return names;
  }

  /**
   * The proxy beans of this factory, resolved once per {@link #bindAll()} pass.
   *
   * <p>Only a specification whose scanned type matched no bean consults this list, so a container
   * with none never pays for it, while several self-warming proxies pay one type lookup and one
   * {@code getBean} per proxy instead of repeating both for every specification.
   */
  private final class AdvisedBeans {

    private @Nullable List<NamedBean> cached;

    private List<NamedBean> all() {
      if (cached == null) {
        String[] names = beanFactory.getBeanNamesForType(Advised.class, false, false);
        List<NamedBean> beans = new ArrayList<>(names.length);
        for (String name : names) {
          if (!isUninstantiatedLazy(name)) {
            beans.add(new NamedBean(name, beanFactory.getBean(name)));
          }
        }
        cached = beans;
      }
      return cached;
    }
  }

  private record NamedBean(String name, Object bean) {}

  /**
   * Returns whether {@code name} is a definition owned by this factory that has not been
   * instantiated yet, which at binding time means a {@code @Lazy} bean: binding runs after every
   * non-lazy singleton exists, and {@code getBeanNamesForType(..., false, false)} never reports a
   * prototype. A name from a parent factory is left alone — this factory's singleton registry cannot
   * tell whether the parent already created it, and skipping it would hide a valid bean.
   *
   * @param name the candidate bean name
   * @return {@code true} if resolving the name would force a lazy singleton into existence
   */
  private boolean isUninstantiatedLazy(String name) {
    return (
      beanFactory instanceof ConfigurableBeanFactory cbf &&
      beanFactory.containsBeanDefinition(name) &&
      !cbf.containsSingleton(name)
    );
  }

  private static IllegalStateException multipleBeans(WarmSpec spec, List<String> names) {
    return new IllegalStateException(
      "@ZetaCached(pattern = \"" +
        spec.pattern().raw() +
        "\") on " +
        spec.plan().specific() +
        " matches several beans: " +
        String.join(", ", names)
    );
  }

  private static IllegalStateException noBean(WarmSpec spec) {
    return new IllegalStateException(
      "@ZetaCached(pattern = \"" +
        spec.pattern().raw() +
        "\") on " +
        spec.plan().specific() +
        " has no bean of type " +
        spec.beanClass().getName()
    );
  }

  /**
   * Candidate beans for one warm specification, split by how they match the scanned bean class: a
   * bean whose ultimate target is that class exactly, and a bean whose target merely inherits it. The
   * exact match wins so a subclass bean cannot answer for its parent's loader; only the winning
   * group's size is checked for uniqueness.
   */
  private static final class BeanMatches {

    private final Class<?> expected;
    private final List<String> exactNames = new ArrayList<>(1);
    private final List<String> inheritedNames = new ArrayList<>(1);
    private @Nullable Object exact;
    private @Nullable Object inherited;

    private BeanMatches(Class<?> expected) {
      this.expected = expected;
    }

    private void record(String name, Object candidate) {
      Class<?> targetClass = AopProxyUtils.ultimateTargetClass(candidate);
      if (targetClass == expected) {
        if (exactNames.isEmpty()) {
          exact = candidate;
        }
        exactNames.add(name);
      } else if (expected.isAssignableFrom(targetClass)) {
        if (inheritedNames.isEmpty()) {
          inherited = candidate;
        }
        inheritedNames.add(name);
      }
    }

    private boolean exactMatched() {
      return !exactNames.isEmpty();
    }

    private Object resolve(WarmSpec spec) {
      List<String> names = exactMatched() ? exactNames : inheritedNames;
      Object bean = exactMatched() ? exact : inherited;
      if (names.size() == 1) {
        return Objects.requireNonNull(bean);
      }
      throw names.isEmpty() ? noBean(spec) : multipleBeans(spec, names);
    }
  }

  /**
   * Background {@link CacheLoader} backing one self-warming {@code @ZetaCached} method.
   *
   * <p>It captures no caller state: each load rebuilds the method's argument from the key's own
   * text — the pattern's literal plus a reversible scalar — invokes the unwrapped target directly
   * while bypassing cache advice, and evaluates a result-only {@code unless} guard. Because the warm
   * scheduler retains it for the full TTL window, it must never retain an invocation, transaction or
   * security context.
   *
   * @param spec       the validated warm specification
   * @param target     the unwrapped target bean instance
   * @param invocable  the concrete method and its packed signature to invoke on {@code target}
   * @param resolver   the plan resolver used to build the {@code unless} evaluation context
   */
  private record AnnotatedLoader(
    WarmSpec spec,
    Object target,
    InvocableMethod invocable,
    PlanResolver resolver
  ) implements CacheLoader<Object> {
    /**
     * Rebuilds the method's argument from {@code key} and invokes the target method directly.
     *
     * @param key the cache key to load
     * @return the loaded value (unwrapped when the method returns {@link java.util.Optional}), or
     *         {@code null} when the key belongs to another pattern or the method returned empty
     * @throws IllegalStateException if the target method throws a checked exception
     */
    @Override
    public @Nullable Object load(String key) {
      @Nullable
      Object[] args = argsOf(key);
      if (args == null) {
        return null;
      }
      try {
        Object value = ZetaCacheInterceptor.invokeBypassingCache(args, target, spec.plan(), invocable);
        return spec.plan().unwrapResult(value);
      } catch (Error | RuntimeException failure) {
        throw failure;
      } catch (Throwable checked) {
        throw new IllegalStateException("background warm load failed for " + spec.plan().specific(), checked);
      }
    }

    /**
     * Determines whether a loaded value is eligible to be written into the cache by rejecting
     * {@code null} and evaluating any configured {@code unless} veto against {@code #result}.
     *
     * @param key   the cache key the value was loaded for
     * @param value the candidate value
     * @return {@code true} if the value is non-null and not vetoed by {@code unless}
     */
    @Override
    public boolean isCacheable(String key, @Nullable Object value) {
      if (value == null) {
        return false;
      }
      CompiledExpression unless = spec.plan().unless();
      if (unless.absent()) {
        return true;
      }
      ZetaEvaluationContext context = unless.needsContext() ? resolver.createResultContext(value) : null;
      return !unless.evalVeto(context);
    }

    /**
     * The method arguments one key reproduces, or {@code null} when the key is not this pattern's.
     */
    private @Nullable Object @Nullable [] argsOf(String key) {
      KeyPattern pattern = spec.pattern();
      if (!pattern.matches(key)) {
        return null;
      }
      if (!pattern.isPrefix()) {
        return ParameterBindings.EMPTY_ARGS;
      }
      Class<?> argumentType = Objects.requireNonNull(spec.argumentType(), "a prefix spec carries its argument type");
      Object argument = decode(key.substring(pattern.literal().length()), argumentType);
      return argument == null ? null : new Object[] { argument };
    }
  }

  /**
   * Representative arguments for one reversible scalar type, used by {@link PlanResolver} to verify
   * that a {@code pattern} key expression is invertible at startup.
   *
   * <p>Every type with at least two distinct values supplies two probes (mixed case and edge
   * whitespace for strings, opposite signs for numbers), so a constant key or a case-, trim- or
   * sign-folding expression fails startup instead of passing a single probe. An enum qualifies only
   * when it declares at least one constant and every constant's {@link Object#toString()} equals
   * its {@link Enum#name()}.
   *
   * @param type the declared parameter type
   * @return one or two probe values, or {@code null} when the type is not reversible
   */
  static Object @Nullable [] probeValues(Class<?> type) {
    Class<?> boxed = ClassUtils.resolvePrimitiveIfNecessary(type);
    ScalarCodec codec = SCALAR_CODECS.get(boxed);
    if (codec != null) {
      return codec.probes();
    }
    if (boxed.isEnum()) {
      Object[] constants = boxed.getEnumConstants();
      if (constants == null || constants.length == 0) {
        return null;
      }
      for (Object constant : constants) {
        if (!((Enum<?>) constant).name().equals(constant.toString())) {
          return null;
        }
      }
      return constants.length == 1
        ? new Object[] { constants[0] }
        : new Object[] { constants[0], constants[constants.length - 1] };
    }
    return null;
  }

  /**
   * Rebuilds one method argument from the key text after its pattern's literal, accepting only the
   * canonical {@link String#valueOf(Object)} spelling so non-canonical forms ({@code "+7"},
   * {@code "007"}, padded floats) cannot mint entries an invalidation never reaches.
   *
   * @param suffix the key text after the pattern's literal
   * @param type   the declared parameter type
   * @return the argument, or {@code null} when the text is not a canonical value of that type
   */
  static @Nullable Object decode(String suffix, Class<?> type) {
    Class<?> boxed = ClassUtils.resolvePrimitiveIfNecessary(type);
    try {
      Object decoded = parse(suffix, boxed);
      return decoded != null && String.valueOf(decoded).equals(suffix) ? decoded : null;
    } catch (RuntimeException malformed) {
      // A key of another shape is a miss for this loader, not an exception on a warm thread.
      return null;
    }
  }

  @SuppressWarnings({ "unchecked", "rawtypes" })
  private static @Nullable Object parse(String suffix, Class<?> boxed) {
    ScalarCodec codec = SCALAR_CODECS.get(boxed);
    if (codec != null) {
      return codec.parser().apply(suffix);
    }
    if (boxed.isEnum()) {
      return Enum.valueOf((Class<? extends Enum>) boxed, suffix);
    }
    return null;
  }
}
