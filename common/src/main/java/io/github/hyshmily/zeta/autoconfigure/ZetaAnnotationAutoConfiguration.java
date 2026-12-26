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
package io.github.hyshmily.zeta.autoconfigure;

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.annotation.AnnotatedWarmLoader;
import io.github.hyshmily.zeta.annotation.PlanResolver;
import io.github.hyshmily.zeta.annotation.ZetaCacheAdvisor;
import io.github.hyshmily.zeta.annotation.ZetaCacheInterceptor;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.executor.TaskErrors;
import org.aopalliance.intercept.MethodInterceptor;
import org.jspecify.annotations.NonNull;
import org.springframework.aop.config.AopConfigUtils;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.ImportBeanDefinitionRegistrar;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Role;
import org.springframework.core.type.AnnotationMetadata;

/**
 * Auto-configuration for the annotation-driven cache verbs
 * {@link io.github.hyshmily.zeta.annotation.ZetaCached @ZetaCached},
 * {@link io.github.hyshmily.zeta.annotation.ZetaPut @ZetaPut} and
 * {@link io.github.hyshmily.zeta.annotation.ZetaInvalidate @ZetaInvalidate}.
 *
 * <p>No switch: the advice only bids for methods that carry one of the three
 * annotations, so an application that never uses them pays a pointcut check per
 * bean and nothing else. Gating on the app-side {@link HotKeyCache} and
 * {@link Zeta} beans keeps the advice out of a Worker-only deployment or any
 * slice without an L1 table for the verbs to address.
 *
 * <p><b>Auto-proxy infrastructure is part of the contract.</b> An
 * {@link org.springframework.aop.Advisor} bean is only applied if an
 * auto-proxy creator exists. Spring Boot installs one only when AspectJ is on
 * the classpath ({@code spring-boot-starter-aop}) or another {@code @Enable*}
 * feature registers one, so relying on the host application would make the
 * three annotations silently inert in a plain {@code spring-boot-starter}
 * application. {@link ProxyCreatorRegistrar} therefore registers the same
 * infrastructure-only creator Spring's own {@code @EnableCaching} /
 * {@code @EnableTransactionManagement} register, idempotently: if the
 * application (or Boot's AOP auto-configuration) already installed a creator
 * under {@link AopConfigUtils#AUTO_PROXY_CREATOR_BEAN_NAME}, it upgrades rather
 * than duplicates it.
 */
@Internal
@AutoConfiguration(after = { ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class })
@ConditionalOnClass(MethodInterceptor.class)
@ConditionalOnBean({ HotKeyCache.class, Zeta.class })
@Import(ZetaAnnotationAutoConfiguration.ProxyCreatorRegistrar.class)
public class ZetaAnnotationAutoConfiguration {

  /**
   * Create the lightweight plan source. It depends only on the bean factory, which backs
   * {@code ${...}} placeholders in the TTL and {@code pattern} attributes.
   *
   * <p>Nothing is registered into external registries while a bean is proxied: resolving a plan
   * validates and records any {@code pattern} locally on this resolver, so
   * {@link ZetaCacheAdvisor}'s creation — which happens while the auto-proxy creator initializes,
   * before BeanPostProcessors are registered — cannot instantiate the engine, the properties, the
   * policy store or a user configurer ahead of their post-processing.
   *
   * @param beanFactory the bean factory backing {@code ${...}} attribute placeholders
   * @return the plan resolver
   */
  @Bean
  @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
  @ConditionalOnMissingBean
  public static PlanResolver zetaPlanResolver(BeanFactory beanFactory) {
    return new PlanResolver(beanFactory);
  }

  /**
   * Bind every {@code @ZetaCached(pattern = ...)} method to its bean as that pattern's loader.
   * The finalizer runs this after all singletons exist, so the plan validated at proxy time can be
   * paired with the target object.
   *
   * <p>The back-off is keyed on the concrete binder, never on the {@code WarmLoaderBinder} interface:
   * any unrelated binder bean the application registers would otherwise silently disable every
   * annotation-declared loader.
   *
   * @param beanFactory the bean factory that owns the target beans
   * @param resolver    the plan resolver holding the validated pattern specifications
   * @param policies    the key policy registry the loaders are registered with
   * @return the binder
   */
  @Bean
  @ConditionalOnMissingBean(AnnotatedWarmLoader.class)
  @ConditionalOnBean(KeyPolicyRegistry.class)
  public AnnotatedWarmLoader annotatedWarmLoader(
    ListableBeanFactory beanFactory,
    PlanResolver resolver,
    KeyPolicyRegistry policies
  ) {
    return new AnnotatedWarmLoader(beanFactory, resolver, policies);
  }

  /**
   * Create the one advice behind the three annotations. The bean is resolved
   * lazily by {@link ZetaCacheAdvisor#INTERCEPTOR_BEAN_NAME}, so this method —
   * and the {@link Zeta} facade it needs — runs when the first advised bean is
   * proxied, not while BeanPostProcessors are being registered.
   *
   * <p>User {@link ZetaErrorListener}s are composed in {@code @Order} and handed to the interceptor
   * so failures reported by the annotation plane flow through the same SPI as executor, scheduler
   * and dispatcher failures.
   *
   * @param zeta          the facade every verb goes through
   * @param cache         the L1 engine behind the fresh-hit fast path
   * @param resolver      the plan source shared with the advisor
   * @param errorListeners ordered provider of user error listeners
   * @return the interceptor
   */
  @Bean(name = ZetaCacheAdvisor.INTERCEPTOR_BEAN_NAME)
  @Lazy
  public ZetaCacheInterceptor zetaCacheInterceptor(
    Zeta zeta,
    HotKeyCache cache,
    PlanResolver resolver,
    ObjectProvider<ZetaErrorListener> errorListeners
  ) {
    return new ZetaCacheInterceptor(zeta, cache, resolver, TaskErrors.compose(errorListeners.orderedStream().toList()));
  }

  /**
   * Register the advice with the auto-proxy creator. Declared {@code static} so
   * the advisor can be created without instantiating the configuration class.
   *
   * <p>{@code ROLE_INFRASTRUCTURE} is load-bearing: the
   * {@code InfrastructureAdvisorAutoProxyCreator} registered below only considers
   * infrastructure-role advisors, so an application-role advisor would be
   * ignored whenever this configuration provides the auto-proxy infrastructure.
   *
   * @param resolver the lightweight plan source
   * @return the advisor
   */
  @Bean
  @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
  @ConditionalOnMissingBean
  public static ZetaCacheAdvisor zetaCacheAdvisor(PlanResolver resolver) {
    return new ZetaCacheAdvisor(resolver);
  }

  /**
   * Registers Spring's infrastructure-only auto-proxy creator, upgrading an
   * existing auto-proxy creator instead of duplicating it, so the three
   * annotations work without {@code spring-boot-starter-aop}. Mirrors what
   * Spring's own {@code @Enable*} selectors do through {@code AutoProxyRegistrar}.
   */
  static final class ProxyCreatorRegistrar implements ImportBeanDefinitionRegistrar {

    @Override
    public void registerBeanDefinitions(
      @NonNull AnnotationMetadata importingClassMetadata,
      @NonNull BeanDefinitionRegistry registry
    ) {
      AopConfigUtils.registerAutoProxyCreatorIfNecessary(registry);
    }
  }
}
