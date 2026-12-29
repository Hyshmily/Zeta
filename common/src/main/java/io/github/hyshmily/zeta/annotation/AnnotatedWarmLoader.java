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
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.policy.KeyDecoder;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyTemplate;
import io.github.hyshmily.zeta.policy.ScalarCodec;
import io.github.hyshmily.zeta.policy.WarmLoaderBinder;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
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
import org.springframework.util.ReflectionUtils;

/**
 * Binds every {@code @ZetaCached(pattern = ...)} method as its pattern's background loader.
 *
 * <p><b>Validated at proxy time, wired after singletons exist.</b> {@link PlanResolver} compiles
 * each template and validates attribute combinations and slot reversibility while beans are proxied;
 * this binder locates the target bean and any explicit {@link KeyDecoder}, unwraps the target,
 * warns about advisors the detached call cannot honor, and registers the loader before freeze.
 *
 * <p><b>The load runs outside the caller's advice chain.</b> It invokes the method reflectively on
 * the unwrapped target, so transaction or method-security advice on the method is absent; when only
 * the proxy exposes the annotated view (a repository or scoped proxy), the call re-enters the chain
 * with no caller state. Pure parameter-only {@code condition} guards run against decoded arguments
 * before invocation, and result-only {@code unless} guards run on the returned value.
 */
@Internal
@Slf4j
public final class AnnotatedWarmLoader implements WarmLoaderBinder {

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
    KeyDecoder decoder = spec.decoderClass() == null ? null : resolveDecoder(spec);
    ProxySupport.Chain chain = ProxySupport.chain(bean, spec.plan().specific());
    Object target = chain.target();

    Class<?> targetClass = ProxySupport.targetClass(target, spec.plan().specific().getDeclaringClass());
    warnUnhonouredAdvice(spec, target, targetClass, chain);
    InvocableMethod invocable = resolver.targetMethod(spec.plan().specific(), target);
    register(spec, new AnnotatedLoader(spec, target, targetClass, invocable, resolver, decoder));
  }

  /**
   * Resolves an explicit {@link KeyDecoder} from a unique Spring bean (including {@code @Lazy} and
   * interface-typed beans), or instantiates it via an accessible no-arg constructor when no bean is
   * registered.
   */
  private KeyDecoder resolveDecoder(WarmSpec spec) {
    Class<? extends KeyDecoder> decoderClass = Objects.requireNonNull(spec.decoderClass());
    String[] names = beanFactory.getBeanNamesForType(decoderClass, false, true);
    if (names.length == 1) {
      return beanFactory.getBean(names[0], decoderClass);
    }
    if (names.length > 1) {
      throw new IllegalStateException(
        "@ZetaCached(pattern = \"" +
          spec.pattern().raw() +
          "\") on " +
          spec.plan().specific() +
          " matches multiple KeyDecoder beans of type " +
          decoderClass.getName() +
          ": " +
          String.join(", ", names)
      );
    }
    if (
      decoderClass.isInterface() ||
      Modifier.isAbstract(decoderClass.getModifiers()) ||
      (decoderClass.isMemberClass() && !Modifier.isStatic(decoderClass.getModifiers()))
    ) {
      throw new IllegalStateException(
        "@ZetaCached(pattern = \"" +
          spec.pattern().raw() +
          "\") on " +
          spec.plan().specific() +
          " declares KeyDecoder " +
          decoderClass.getName() +
          ", which is neither a Spring bean nor a concrete top-level/static class"
      );
    }
    try {
      Constructor<? extends KeyDecoder> constructor = decoderClass.getDeclaredConstructor();
      ReflectionUtils.makeAccessible(constructor);
      return constructor.newInstance();
    } catch (NoSuchMethodException missing) {
      throw new IllegalStateException(
        "@ZetaCached(pattern = \"" +
          spec.pattern().raw() +
          "\") on " +
          spec.plan().specific() +
          " declares KeyDecoder " +
          decoderClass.getName() +
          " with no Spring bean and no accessible no-arg constructor",
        missing
      );
    } catch (InstantiationException | IllegalAccessException | InvocationTargetException failure) {
      throw new IllegalStateException(
        "@ZetaCached(pattern = \"" +
          spec.pattern().raw() +
          "\") on " +
          spec.plan().specific() +
          " failed to instantiate KeyDecoder " +
          decoderClass.getName(),
        failure
      );
    }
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
   * <p>It captures no caller state: each load rebuilds the method's arguments from the key via the
   * compiled {@link KeyTemplate} or explicit {@link KeyDecoder}, evaluates any pure parameter-only
   * {@code condition} guard against those arguments, invokes the target while bypassing cache
   * advice, and evaluates any result-only {@code unless} guard.
   *
   * @param spec        the validated warm specification
   * @param target      the unwrapped target bean instance (or proxy fallback)
   * @param targetClass the authoritative target class used for {@code condition} contexts
   * @param invocable   the concrete method and its packed signature to invoke on {@code target}
   * @param resolver    the plan resolver used to build {@code condition}/{@code unless} contexts
   * @param decoder     the explicit {@link KeyDecoder}, or {@code null} for template/exact shapes
   */
  private record AnnotatedLoader(
    WarmSpec spec,
    Object target,
    Class<?> targetClass,
    InvocableMethod invocable,
    PlanResolver resolver,
    @Nullable KeyDecoder decoder
  ) implements CacheLoader<Object> {
    @Override
    public @Nullable Object load(String key) {
      @Nullable
      Object[] args = argsOf(key);
      if (args == null) {
        log.debug(
          "warm load skipped for key '{}' on {}: key did not match or decode",
          CacheKeysPolicy.formatForLog(key),
          spec.plan().specific()
        );
        return null;
      }
      CompiledExpression condition = spec.plan().condition();
      if (!condition.absent()) {
        ZetaEvaluationContext context = condition.needsGuardContext()
          ? resolver.createContext(spec.plan(), target, targetClass, args)
          : null;
        if (!condition.evalAdmission(args, context)) {
          log.debug(
            "warm load skipped for key '{}' on {}: condition evaluated to false",
            CacheKeysPolicy.formatForLog(key),
            spec.plan().specific()
          );
          return null;
        }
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

    private @Nullable Object @Nullable [] argsOf(String key) {
      KeyPattern pattern = spec.pattern();
      if (pattern.isExact()) {
        return pattern.matches(key) ? ParameterBindings.EMPTY_ARGS : null;
      }
      if (decoder != null) {
        if (!pattern.matches(key)) {
          return null;
        }
        @Nullable
        Object[] decoded = decoder.decode(key);
        if (decoded == null) {
          return null;
        }
        validateDecodedArgs(decoded, key);
        return decoded;
      }
      // KeyTemplate.decode validates leading literal, tail, separators, bounds, and canonical grammar.
      KeyTemplate template = Objects.requireNonNull(spec.template(), "a template spec carries its compiled template");
      return template.decode(key);
    }

    private void validateDecodedArgs(@Nullable Object[] decoded, String key) {
      Class<?>[] expected = spec.parameterTypes();
      boolean varArgs = spec.plan().specific().isVarArgs();
      int fixedCount = varArgs ? expected.length - 1 : expected.length;
      if (varArgs ? decoded.length < fixedCount : decoded.length != expected.length) {
        throw decoderContractError(
          key,
          "returned " +
            decoded.length +
            " argument(s), expected " +
            (varArgs ? "at least " + fixedCount : expected.length)
        );
      }
      for (int i = 0; i < fixedCount; i++) {
        validateArg(key, i, expected[i], decoded[i]);
      }
      if (!varArgs) {
        return;
      }
      Class<?> tailArrayType = expected[fixedCount];
      if (
        decoded.length == expected.length &&
        (decoded[fixedCount] == null || tailArrayType.isInstance(decoded[fixedCount]))
      ) {
        return;
      }
      Class<?> componentType = Objects.requireNonNull(tailArrayType.getComponentType());
      for (int i = fixedCount; i < decoded.length; i++) {
        validateArg(key, i, componentType, decoded[i]);
      }
    }

    private void validateArg(String key, int index, Class<?> expectedType, @Nullable Object value) {
      if (value == null) {
        if (expectedType.isPrimitive()) {
          throw decoderContractError(
            key,
            "returned null for primitive parameter " + index + " (" + expectedType.getName() + ")"
          );
        }
        return;
      }
      Class<?> boxed = ScalarCodec.box(expectedType);
      if (!boxed.isInstance(value)) {
        throw decoderContractError(
          key,
          "returned " + value.getClass().getName() + " for parameter " + index + ", expected " + expectedType.getName()
        );
      }
    }

    private IllegalStateException decoderContractError(String key, String detail) {
      return new IllegalStateException(
        "KeyDecoder " +
          Objects.requireNonNull(spec.decoderClass()).getName() +
          " for @ZetaCached(pattern = \"" +
          spec.pattern().raw() +
          "\") on " +
          spec.plan().specific() +
          " decoding '" +
          CacheKeysPolicy.formatForLog(key) +
          "' " +
          detail
      );
    }
  }
}
