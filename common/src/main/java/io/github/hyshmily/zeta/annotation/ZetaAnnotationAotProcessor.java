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

import io.github.hyshmily.zeta.policy.KeyDecoder;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.ExecutableMode;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotationFilter;
import org.springframework.core.annotation.MergedAnnotation;
import org.springframework.core.annotation.MergedAnnotations;
import org.springframework.core.annotation.RepeatableContainers;
import org.springframework.util.ReflectionUtils;

/**
 * Registers AOT reflection hints for annotated bean methods, explicit {@link KeyDecoder}
 * constructors, and enum parameter types used by self-warming {@link ZetaCached} methods.
 */
@Internal
public final class ZetaAnnotationAotProcessor implements BeanRegistrationAotProcessor {

  private static final RepeatableContainers REPEATABLE_VERBS = RepeatableContainers.of(
    ZetaInvalidate.class,
    ZetaInvalidates.class
  ).and(ZetaPuts.class, ZetaPut.class);

  @Override
  public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean registeredBean) {
    Class<?> beanClass = registeredBean.getBeanClass();
    Set<Class<?>> enumTypes = new LinkedHashSet<>();
    Set<Class<?>> decoderTypes = new LinkedHashSet<>();
    List<Method> annotatedMethods = new ArrayList<>();
    for (Method method : ReflectionUtils.getUniqueDeclaredMethods(beanClass)) {
      MergedAnnotations annotations = MergedAnnotations.from(
        method,
        MergedAnnotations.SearchStrategy.TYPE_HIERARCHY,
        REPEATABLE_VERBS,
        AnnotationFilter.PLAIN
      );
      if (!hasCacheVerb(annotations)) {
        continue;
      }
      annotatedMethods.add(method);
      collectWarmHints(beanClass, method, annotations, decoderTypes, enumTypes);
    }
    if (annotatedMethods.isEmpty()) {
      return null;
    }
    return (generationContext, beanRegistrationCode) -> {
      RuntimeHints hints = generationContext.getRuntimeHints();
      for (Method method : annotatedMethods) {
        hints.reflection().registerMethod(method, ExecutableMode.INVOKE);
      }
      for (Class<?> decoderType : decoderTypes) {
        hints.reflection().registerType(decoderType, MemberCategory.INVOKE_DECLARED_CONSTRUCTORS);
      }
      for (Class<?> enumType : enumTypes) {
        hints.reflection().registerType(enumType, MemberCategory.INVOKE_PUBLIC_METHODS);
      }
    };
  }

  private static void collectWarmHints(
    Class<?> beanClass,
    Method method,
    MergedAnnotations annotations,
    Set<Class<?>> decoderTypes,
    Set<Class<?>> enumTypes
  ) {
    MergedAnnotation<ZetaCached> cached = annotations.get(ZetaCached.class);
    if (!cached.isPresent()) {
      return;
    }
    Class<?> decoder = cached.getClass("decoder");
    if (decoder != KeyDecoder.None.class && decoder != KeyDecoder.class) {
      decoderTypes.add(decoder);
    }
    if (cached.getString("pattern").isBlank()) {
      return;
    }
    Class<?>[] erased = method.getParameterTypes();
    for (int i = 0; i < erased.length; i++) {
      Class<?> resolved = ResolvableType.forMethodParameter(method, i, beanClass).resolve(erased[i]);
      if (resolved.isEnum()) {
        enumTypes.add(resolved);
      }
    }
  }

  private static boolean hasCacheVerb(MergedAnnotations annotations) {
    return (
      annotations.isPresent(ZetaCached.class) ||
      annotations.isPresent(ZetaPut.class) ||
      annotations.isPresent(ZetaPuts.class) ||
      annotations.isPresent(ZetaInvalidate.class) ||
      annotations.isPresent(ZetaInvalidates.class)
    );
  }
}
