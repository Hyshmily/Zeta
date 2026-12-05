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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.annotation.support.NamespaceKeys;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.policy.KeyFormat;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import java.lang.reflect.Method;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Pins the plan-time namespace checks: the configured format decides the key shape. */
class PlanResolverNamespaceTest {

  private PlanResolver resolver;

  @BeforeEach
  void setUp() {
    NamespacePolicyRegistry contracts = new NamespacePolicyRegistry(new ZetaProperties(), null);
    NamespaceKeys keys = new NamespaceKeys(
      KeyFormat.TYPED,
      Map.of("plainUsers", KeyFormat.PLAIN, "dup", KeyFormat.PLAIN, "mixed", KeyFormat.PLAIN)
    );
    resolver = new PlanResolver(null, () -> contracts, () -> keys);
  }

  static final class PlainNamespace {

    @ZetaCached(cache = "plainUsers", key = "#id")
    public String load(Long id) {
      return String.valueOf(id);
    }
  }

  static final class ClearingService {

    @ZetaInvalidate(cache = "plainUsers", allEntries = true)
    public void clear() {}
  }

  @Test
  void aTableWideClearAfterAPlainDeclarationDoesNotConflict() throws Exception {
    Method load = PlainNamespace.class.getDeclaredMethod("load", Long.class);
    Method clear = ClearingService.class.getDeclaredMethod("clear");

    assertThat(resolver.matches(load, PlainNamespace.class)).isTrue();
    assertThat(resolver.matches(clear, ClearingService.class)).isTrue();
  }

  @Test
  void aTableWideClearBeforeAPlainDeclarationDoesNotConflict() throws Exception {
    Method load = PlainNamespace.class.getDeclaredMethod("load", Long.class);
    Method clear = ClearingService.class.getDeclaredMethod("clear");

    assertThat(resolver.matches(clear, ClearingService.class)).isTrue();
    assertThat(resolver.matches(load, PlainNamespace.class)).isTrue();
  }

  static final class DefaultKey {

    @ZetaCached(cache = "plainUsers")
    public String load(Long id) {
      return String.valueOf(id);
    }
  }

  @Test
  void aPlainNamespaceRejectsTheDefaultKey() throws Exception {
    Method load = DefaultKey.class.getDeclaredMethod("load", Long.class);

    assertThatThrownBy(() -> resolver.matches(load, DefaultKey.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot use a default key");
  }

  static final class BadKey {

    @ZetaCached(cache = "fresh", key = "'unclosed")
    public String load(String id) {
      return id;
    }
  }

  @Test
  void aScanThatFailsPublishesNoWarmSpec() throws Exception {
    Method load = BadKey.class.getDeclaredMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(load, BadKey.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot be parsed");
    assertThat(resolver.warmSpecs()).isEmpty();
  }

  @Test
  void aFailedSecondWarmLoader_shouldNotPublishEitherDeclaration() throws Exception {
    Method first = FirstLoader.class.getDeclaredMethod("load", String.class);
    Method second = SecondLoader.class.getDeclaredMethod("load", String.class);

    assertThat(resolver.matches(first, FirstLoader.class)).isTrue();
    assertThat(resolver.warmSpecs()).hasSize(1);
    assertThatThrownBy(() -> resolver.matches(second, SecondLoader.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("declares more than one selfWarmLoader method");

    assertThat(resolver.warmSpecs()).hasSize(1);
    assertThat(resolver.warmSpecs().iterator().next().beanClass()).isEqualTo(FirstLoader.class);
  }

  @Test
  void siblingSubclassesSharingANamespaceFailInsteadOfDroppingOne() throws Exception {
    Method load = ParentLoader.class.getDeclaredMethod("load", String.class);

    assertThat(resolver.matches(load, SiblingLoaderA.class)).isTrue();
    assertThatThrownBy(() -> resolver.matches(load, SiblingLoaderB.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("declares more than one selfWarmLoader method")
      .hasMessageContaining(SiblingLoaderA.class.getName())
      .hasMessageContaining(SiblingLoaderB.class.getName());
  }

  @Test
  void parentAndChildBeansSharingANamespaceFailInsteadOfOverwritingTheParent() throws Exception {
    Method load = ParentLoader.class.getDeclaredMethod("load", String.class);

    assertThat(resolver.matches(load, ParentLoader.class)).isTrue();
    assertThatThrownBy(() -> resolver.matches(load, ChildLoader.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("declares more than one selfWarmLoader method")
      .hasMessageContaining(ParentLoader.class.getName())
      .hasMessageContaining(ChildLoader.class.getName());
  }

  static final class MixedPlainReads {

    @ZetaCached(cache = "mixed", key = "#id", selfWarmLoader = true)
    public String byId(String id) {
      return id;
    }

    @ZetaCached(cache = "mixed", key = "#email")
    public String byEmail(String email) {
      return email;
    }
  }

  @Test
  void aPlainNamespaceRejectsASelfWarmLoaderNextToAnotherReadMethod() throws Exception {
    Method byId = MixedPlainReads.class.getDeclaredMethod("byId", String.class);

    assertThatThrownBy(() -> resolver.matches(byId, MixedPlainReads.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot bind a selfWarmLoader")
      .hasMessageContaining("byEmail");
  }

  static final class FirstLoader {

    @ZetaCached(cache = "dup", key = "#id", selfWarmLoader = true)
    public String load(String id) {
      return id;
    }
  }

  static final class SecondLoader {

    @ZetaCached(cache = "dup", key = "#id", selfWarmLoader = true)
    public String load(String id) {
      return id;
    }
  }

  static class ParentLoader {

    @ZetaCached(cache = "shared", key = "#id", selfWarmLoader = true)
    public String load(String id) {
      return id;
    }
  }

  static final class SiblingLoaderA extends ParentLoader {}

  static final class SiblingLoaderB extends ParentLoader {}

  /** A distinct bean that inherits the parent's warmed method and namespace. */
  static final class ChildLoader extends ParentLoader {}
}
