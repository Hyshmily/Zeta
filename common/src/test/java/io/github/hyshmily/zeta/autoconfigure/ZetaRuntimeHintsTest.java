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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.annotation.ZetaAnnotationAotProcessor;
import io.github.hyshmily.zeta.annotation.ZetaCached;
import io.github.hyshmily.zeta.annotation.ZetaInvalidate;
import io.github.hyshmily.zeta.annotation.ZetaInvalidates;
import io.github.hyshmily.zeta.annotation.ZetaPut;
import io.github.hyshmily.zeta.annotation.ZetaPuts;
import io.github.hyshmily.zeta.annotation.support.ZetaEvaluationContext;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.policy.KeyDecoder;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.aot.generate.GenerationContext;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.TypeHint;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationCode;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.beans.factory.support.RootBeanDefinition;

/** Tests {@link ZetaRuntimeHints}, {@link ZetaAnnotationAotProcessor}, and {@code META-INF/spring/aot.factories}. */
@ZetaContractTest
class ZetaRuntimeHintsTest {

  static class PlainBean {

    public String ping() {
      return "pong";
    }
  }

  enum HintMode {
    FAST,
    SAFE,
  }

  static class SampleDecoder implements KeyDecoder {

    @Override
    public Object[] decode(String key) {
      return new Object[0];
    }
  }

  static class AnnotatedBean {

    @ZetaCached(key = "'k:' + #id")
    public String read(String id) {
      return id;
    }

    @ZetaCached(pattern = "mode:{mode}:{id}", decoder = SampleDecoder.class)
    public String warmWithDecoderAndEnum(HintMode mode, Long id) {
      return mode + ":" + id;
    }

    @ZetaPut(key = "'a:' + #id")
    @ZetaPut(key = "'b:' + #id")
    public String write(String id) {
      return id;
    }

    @ZetaInvalidate(key = "'k:' + #id")
    @ZetaInvalidate(key = "'m:' + #id")
    public void evict(String id) {}

    @ZetaPuts({ @ZetaPut(key = "'p1:' + #id"), @ZetaPut(key = "'p2:' + #id") })
    public String writeContainer(String id) {
      return id;
    }

    @ZetaInvalidates({ @ZetaInvalidate(key = "'i1:' + #id"), @ZetaInvalidate(key = "'i2:' + #id") })
    public void evictContainer(String id) {}

    public String untouched() {
      return "no-hint";
    }
  }

  @Test
  void runtimeHintsRegisterAllRequiredTypes() {
    RuntimeHints hints = new RuntimeHints();
    new ZetaRuntimeHints().registerHints(hints, getClass().getClassLoader());

    for (Class<?> type : List.of(
      ZetaEvaluationContext.class,
      ZetaEvaluationContext.Root.class,
      WireFrame.class,
      ZetaEndpoint.class,
      TopKey.class,
      EntryView.class,
      ZetaAppProperties.class,
      ZetaCacheProperties.class,
      ZetaCircuitBreakerProperties.class,
      ZetaClusterProperties.class,
      ZetaDetectorProperties.class,
      ZetaExecutorProperties.class,
      ZetaLoadProperties.class,
      ZetaMonitorProperties.class,
      ZetaReportProperties.class,
      ZetaWarmProperties.class,
      CacheSyncProperties.class,
      DecisionProperties.class,
      TransportProperties.class,
      TransportProperties.Tls.class
    )) {
      assertThat(RuntimeHintsPredicates.reflection().onType(type)).as("hints for %s", type.getName()).accepts(hints);
    }
  }

  @Test
  void annotationAotProcessorRegistersInvokeHintsOnlyForAnnotatedBeansAndMethods() {
    DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
    beanFactory.registerBeanDefinition("plain", new RootBeanDefinition(PlainBean.class));
    beanFactory.registerBeanDefinition("annotated", new RootBeanDefinition(AnnotatedBean.class));

    ZetaAnnotationAotProcessor processor = new ZetaAnnotationAotProcessor();
    assertThat(processor.processAheadOfTime(RegisteredBean.of(beanFactory, "plain"))).isNull();

    BeanRegistrationAotContribution contribution = processor.processAheadOfTime(
      RegisteredBean.of(beanFactory, "annotated")
    );
    assertThat(contribution).isNotNull();

    RuntimeHints hints = new RuntimeHints();
    GenerationContext generationContext = org.mockito.Mockito.mock(GenerationContext.class);
    org.mockito.Mockito.when(generationContext.getRuntimeHints()).thenReturn(hints);
    contribution.applyTo(generationContext, org.mockito.Mockito.mock(BeanRegistrationCode.class));

    assertThat(RuntimeHintsPredicates.reflection().onMethod(AnnotatedBean.class, "read").invoke()).accepts(hints);
    assertThat(
      RuntimeHintsPredicates.reflection().onMethod(AnnotatedBean.class, "warmWithDecoderAndEnum").invoke()
    ).accepts(hints);
    assertThat(RuntimeHintsPredicates.reflection().onMethod(AnnotatedBean.class, "write").invoke()).accepts(hints);
    assertThat(RuntimeHintsPredicates.reflection().onMethod(AnnotatedBean.class, "writeContainer").invoke()).accepts(
      hints
    );
    assertThat(RuntimeHintsPredicates.reflection().onMethod(AnnotatedBean.class, "evict").invoke()).accepts(hints);
    assertThat(RuntimeHintsPredicates.reflection().onMethod(AnnotatedBean.class, "evictContainer").invoke()).accepts(
      hints
    );
    assertThat(RuntimeHintsPredicates.reflection().onMethod(AnnotatedBean.class, "untouched").invoke()).rejects(hints);

    TypeHint decoderHint = hints.reflection().getTypeHint(SampleDecoder.class);
    assertThat(decoderHint).isNotNull();
    assertThat(decoderHint.getMemberCategories()).contains(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS);

    TypeHint enumHint = hints.reflection().getTypeHint(HintMode.class);
    assertThat(enumHint).isNotNull();
    assertThat(enumHint.getMemberCategories()).contains(MemberCategory.INVOKE_PUBLIC_METHODS);

    assertThat(hints.reflection().getTypeHint(KeyDecoder.None.class)).isNull();
    assertThat(hints.reflection().getTypeHint(KeyDecoder.class)).isNull();
  }

  static class ForegroundEnumBean {

    @ZetaCached(key = "'plain:' + #mode")
    public String read(HintMode mode) {
      return mode.name();
    }
  }

  @Test
  void annotationAotProcessorSkipsEnumHintWithoutWarmPattern() {
    DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
    beanFactory.registerBeanDefinition("fg", new RootBeanDefinition(ForegroundEnumBean.class));
    BeanRegistrationAotContribution contribution = new ZetaAnnotationAotProcessor().processAheadOfTime(
      RegisteredBean.of(beanFactory, "fg")
    );
    assertThat(contribution).isNotNull();

    RuntimeHints hints = new RuntimeHints();
    GenerationContext generationContext = org.mockito.Mockito.mock(GenerationContext.class);
    org.mockito.Mockito.when(generationContext.getRuntimeHints()).thenReturn(hints);
    contribution.applyTo(generationContext, org.mockito.Mockito.mock(BeanRegistrationCode.class));

    assertThat(hints.reflection().getTypeHint(HintMode.class)).isNull();
    assertThat(hints.reflection().getTypeHint(KeyDecoder.None.class)).isNull();
  }

  @Test
  void aotFactoriesRegistersBothComponents() throws IOException {
    try (InputStream stream = getClass().getClassLoader().getResourceAsStream("META-INF/spring/aot.factories")) {
      assertThat(stream).isNotNull();
      String content = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
      assertThat(content)
        .contains("org.springframework.aot.hint.RuntimeHintsRegistrar")
        .contains(ZetaRuntimeHints.class.getName())
        .contains("org.springframework.beans.factory.aot.BeanRegistrationAotProcessor")
        .contains(ZetaAnnotationAotProcessor.class.getName());
    }
  }
}
