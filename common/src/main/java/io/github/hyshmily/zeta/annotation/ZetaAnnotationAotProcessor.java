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

import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.ExecutableMode;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.annotation.AnnotationFilter;
import org.springframework.core.annotation.MergedAnnotations;
import org.springframework.core.annotation.RepeatableContainers;
import org.springframework.util.ReflectionUtils;

/**
 * Registers method-invocation AOT hints for bean methods carrying Zeta cache annotations so
 * reflective background refreshes work in native images.
 */
@Internal
public final class ZetaAnnotationAotProcessor implements BeanRegistrationAotProcessor {

  private static final RepeatableContainers REPEATABLE_VERBS = RepeatableContainers.of(
    ZetaInvalidate.class,
    ZetaInvalidates.class
  ).and(ZetaPuts.class, ZetaPut.class);

  @Override
  public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean registeredBean) {
    @Nullable
    Class<?> beanClass = registeredBean.getBeanClass();
    if (beanClass == null) {
      return null;
    }
    List<Method> annotatedMethods = collectAnnotatedMethods(beanClass);
    if (annotatedMethods.isEmpty()) {
      return null;
    }
    return (generationContext, beanRegistrationCode) -> {
      RuntimeHints hints = generationContext.getRuntimeHints();
      for (Method method : annotatedMethods) {
        hints.reflection().registerMethod(method, ExecutableMode.INVOKE);
      }
    };
  }

  private static List<Method> collectAnnotatedMethods(Class<?> beanClass) {
    List<Method> found = new ArrayList<>();
    for (Method method : ReflectionUtils.getUniqueDeclaredMethods(beanClass)) {
      if (hasCacheVerb(method)) {
        found.add(method);
      }
    }
    return found;
  }

  private static boolean hasCacheVerb(Method method) {
    MergedAnnotations annotations = MergedAnnotations.from(
      method,
      MergedAnnotations.SearchStrategy.TYPE_HIERARCHY,
      REPEATABLE_VERBS,
      AnnotationFilter.PLAIN
    );
    return (
      annotations.isPresent(ZetaCached.class) ||
      annotations.isPresent(ZetaPut.class) ||
      annotations.isPresent(ZetaPuts.class) ||
      annotations.isPresent(ZetaInvalidate.class) ||
      annotations.isPresent(ZetaInvalidates.class)
    );
  }
}
