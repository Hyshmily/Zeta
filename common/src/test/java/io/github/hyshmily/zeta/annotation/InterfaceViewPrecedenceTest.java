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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.DefaultPointcutAdvisor;

/**
 * Pins interface-view precedence, inheritance resolution, sibling conflicts, and parameter-name
 * ownership across class and interface hierarchies.
 */
@ZetaUnitTest
class InterfaceViewPrecedenceTest {

  private final AtomicReference<String> lastKey = new AtomicReference<>();
  private PlanResolver resolver;
  private HotKeyCache cache;
  private AnnotationHarness harness;

  @BeforeEach
  void setUp() {
    resolver = new PlanResolver(null);
    cache = mock(HotKeyCache.class);
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      lastKey.set(invocation.getArgument(0));
      CacheLoader<Object> loader = invocation.getArgument(1);
      return loader.load(invocation.getArgument(0));
    });
    harness = AnnotationHarness.create(mock(Zeta.class), cache, resolver);
  }

  private String callCovariant(Class<?> first, Class<?> second) {
    ProxyFactory factory = new ProxyFactory();
    factory.setInterfaces(first, second);
    factory.addAdvisor(harness.advisor());
    factory.addAdvisor(
      new DefaultPointcutAdvisor((MethodInterceptor) invocation -> "v-" + invocation.getArguments()[0])
    );
    TextView service = (TextView) factory.getProxy();
    assertThat(service.load("42")).isEqualTo("v-42");
    return lastKey.get();
  }

  interface ObjectView {
    Object load(String id);
  }

  interface TextView {
    @ZetaCached(key = "'users:' + #root.methodName + ':' + #p0")
    String load(String id);
  }

  @Test
  void covariantDeclarationWinsRegardlessOfOrder() {
    assertThat(callCovariant(ObjectView.class, TextView.class)).isEqualTo("users:load:42");
    lastKey.set(null);
    assertThat(callCovariant(TextView.class, ObjectView.class)).isEqualTo("users:load:42");
  }

  interface ParentRepo {
    @ZetaCached(key = "'parent:' + #id")
    String find(Object id);
  }

  interface ChildRepo extends ParentRepo {
    @Override
    @ZetaCached(key = "'child:' + #id")
    String find(Object id);
  }

  static class ParentImpl implements ParentRepo {

    @Override
    public String find(Object id) {
      return "impl-" + id;
    }
  }

  @Test
  void childViewOwnsThePlanBehindAParentTypedCall() {
    ProxyFactory factory = new ProxyFactory();
    factory.setTarget(new ParentImpl());
    factory.addInterface(ChildRepo.class);
    factory.addAdvisor(harness.advisor());
    factory.addAdvisor(
      new DefaultPointcutAdvisor((MethodInterceptor) invocation -> "v-" + invocation.getArguments()[0])
    );

    ParentRepo repo = (ParentRepo) factory.getProxy();
    assertThat(repo.find("42")).isEqualTo("v-42");
    assertThat(lastKey.get()).isEqualTo("child:42");
  }

  interface CachedVerb {
    @ZetaCached(key = "'users:' + (#p0)")
    String load(String id);
  }

  interface PutVerb {
    @ZetaPut(key = "'users:' + (#p0)")
    String load(String id);
  }

  static class TwoInterfaceConflict implements CachedVerb, PutVerb {

    @Override
    public String load(String id) {
      return id;
    }
  }

  interface FirstCached {
    @ZetaCached(key = "'first:' + (#p0)")
    String load(String id);
  }

  interface SecondCached {
    @ZetaCached(key = "'second:' + (#p0)")
    String load(String id);
  }

  static class SameVerbConflict implements FirstCached, SecondCached {

    @Override
    public String load(String id) {
      return id;
    }
  }

  interface ThirdCached {
    @ZetaCached(key = "'first:' + (#p0)")
    String load(String id);
  }

  static class SameVerbAgreement implements FirstCached, ThirdCached {

    @Override
    public String load(String id) {
      return id;
    }
  }

  interface FirstInvalidations {
    @ZetaInvalidate(key = "'first:' + (#p0)")
    @ZetaInvalidate(key = "'second:' + (#p0)")
    String update(String id);
  }

  interface SecondInvalidations {
    @ZetaInvalidate(key = "'second:' + (#p0)")
    @ZetaInvalidate(key = "'first:' + (#p0)")
    String update(String id);
  }

  static class FlippedInvalidations implements FirstInvalidations, SecondInvalidations {

    @Override
    public String update(String id) {
      return id;
    }
  }

  interface GenericReader<T> {
    @ZetaCached(key = "'users:' + (#p0)")
    T get(T id);
  }

  static class GenericReaderImpl implements GenericReader<String> {

    @Override
    @ZetaPut(key = "'users:' + (#p0)")
    public String get(String id) {
      return id;
    }
  }

  interface DiamondSuper {
    @ZetaCached(key = "'v1:' + #id")
    String load(String id);
  }

  interface DiamondSub extends DiamondSuper {
    @Override
    @ZetaCached(key = "'v2:' + #id")
    String load(String id);
  }

  interface DiamondOther {
    @ZetaCached(key = "'v1:' + #id")
    String load(String id);
  }

  static class DiamondImpl implements DiamondSub, DiamondOther {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  static class AnnotatedUnrelatedDiamondImpl implements DiamondSub, DiamondOther {

    @Deprecated
    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  static class InheritedCachedReader {

    @ZetaCached(key = "'parent:' + (#p0)")
    public String load(String id) {
      return "parent-" + id;
    }
  }

  interface AddedCachedView {
    @ZetaCached(key = "'added:' + (#p0)")
    String load(String id);
  }

  static class InheritedAndAddedReader extends InheritedCachedReader implements AddedCachedView {}

  interface ConflictingLeftView {
    @ZetaCached(key = "'shared:' + (#id)")
    String load(String id);
  }

  interface ConflictingRightView {
    @ZetaPut(key = "'shared:' + (#id)")
    String load(String id);
  }

  interface ConflictingDiamondView extends ConflictingLeftView, ConflictingRightView {}

  static Stream<Arguments> conflictingDeclarations() {
    return Stream.of(
      Arguments.of(TwoInterfaceConflict.class, "load", String.class, new String[] { "mutually exclusive" }),
      Arguments.of(SameVerbConflict.class, "load", String.class, new String[] { "conflicting @ZetaCached" }),
      Arguments.of(FlippedInvalidations.class, "update", String.class, new String[] { "conflicting @ZetaInvalidate" }),
      Arguments.of(
        GenericReaderImpl.class,
        "get",
        Object.class,
        new String[] { "mutually exclusive", "conflicting verbs:", "@ZetaCached", "@ZetaPut" }
      ),
      Arguments.of(DiamondImpl.class, "load", String.class, new String[] { "conflicting @ZetaCached", "v1", "v2" }),
      Arguments.of(
        AnnotatedUnrelatedDiamondImpl.class,
        "load",
        String.class,
        new String[] { "conflicting @ZetaCached" }
      ),
      Arguments.of(InheritedAndAddedReader.class, "load", String.class, new String[] { "conflicting @ZetaCached" }),
      Arguments.of(ConflictingDiamondView.class, "load", String.class, new String[] { "mutually exclusive" })
    );
  }

  @ParameterizedTest
  @MethodSource("conflictingDeclarations")
  void conflictingDeclarationsFailResolution(Class<?> type, String name, Class<?> param, String[] fragments)
    throws NoSuchMethodException {
    Method method = type.getMethod(name, param);
    assertThatThrownBy(() -> resolver.matches(method, type))
      .isInstanceOf(IllegalStateException.class)
      .satisfies(error -> {
        for (String fragment : fragments) {
          assertThat(error.getMessage()).contains(fragment);
        }
      });
  }

  interface LeftView {
    @ZetaCached(key = "'shared:' + (#id)")
    String load(String id);
  }

  interface RightView {
    String load(String id);
  }

  interface DiamondView extends LeftView, RightView {}

  @Test
  void agreeingAndSiblingInterfacesShareOnePlan() throws NoSuchMethodException {
    assertThat(
      resolver.matches(SameVerbAgreement.class.getMethod("load", String.class), SameVerbAgreement.class)
    ).isTrue();
    assertThat(resolver.matches(RightView.class.getMethod("load", String.class), DiamondView.class)).isTrue();
  }

  interface DefaultCachedReader {
    @ZetaCached(key = "'interface-cache:' + (#p0)")
    String load(String id);
  }

  static class ImplCachedReader implements DefaultCachedReader {

    @Override
    @ZetaCached(key = "'impl-cache:' + ('fixed')")
    public String load(String id) {
      return "impl-" + id;
    }
  }

  static class BaseCachedReader {

    @ZetaCached(key = "'base:' + (#p0)")
    public String load(String id) {
      return "base-" + id;
    }
  }

  static class OverridingCachedReader extends BaseCachedReader {

    @Override
    public String load(String id) {
      return "override-" + id;
    }
  }

  interface BaseApi {
    @ZetaCached(key = "'interface:' + (#p0)")
    String load(String id);
  }

  static class BaseApiImpl implements BaseApi {

    @Override
    @ZetaCached(key = "'base:' + (#p0)")
    public String load(String id) {
      return "base-" + id;
    }
  }

  static class AuditedApi extends BaseApiImpl {

    @Override
    public String load(String id) {
      return "audited-" + super.load(id);
    }
  }

  static class ParentCached {

    @ZetaCached(key = "'parent:' + (#p0)")
    public String load(String id) {
      return "parent-" + id;
    }
  }

  static class ChildCached extends ParentCached {

    @Override
    @ZetaCached(key = "'child:' + (#p0)")
    public String load(String id) {
      return "child-" + id;
    }
  }

  static class GrandChildCached extends ChildCached {

    @Override
    public String load(String id) {
      return "grandchild-" + super.load(id);
    }
  }

  interface SuperApi {
    @ZetaCached(key = "'super:' + (#p0)")
    String load(String id);
  }

  interface SubApi extends SuperApi {
    @Override
    @ZetaCached(key = "'sub:' + (#p0)")
    String load(String id);
  }

  static class SubApiImpl implements SubApi {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  void hierarchyPrecedenceFavorsNearestClassThenSubInterface() {
    assertThat(
      harness.<DefaultCachedReader>jdkProxy(new ImplCachedReader(), DefaultCachedReader.class).load("42")
    ).isEqualTo("impl-42");
    assertThat(lastKey.get()).isEqualTo("impl-cache:fixed");

    assertThat(harness.proxy(new OverridingCachedReader()).load("42")).isEqualTo("override-42");
    assertThat(lastKey.get()).isEqualTo("base:42");

    assertThat(harness.<BaseApi>jdkProxy(new AuditedApi(), BaseApi.class).load("42")).isEqualTo("audited-base-42");
    assertThat(lastKey.get()).isEqualTo("base:42");

    assertThat(harness.proxy(new GrandChildCached()).load("42")).isEqualTo("grandchild-child-42");
    assertThat(lastKey.get()).isEqualTo("child:42");

    assertThat(harness.<SubApi>jdkProxy(new SubApiImpl(), SubApi.class).load("42")).isEqualTo("impl-42");
    assertThat(lastKey.get()).isEqualTo("sub:42");
  }

  interface RenamedParameterReader {
    @ZetaCached(key = "'users:' + (#id + ':' + #root.methodName + ':' + #root.targetClass.simpleName)")
    String load(String id);
  }

  static class RenamedParameterReaderImpl implements RenamedParameterReader {

    @Override
    public String load(String value) {
      return "impl-" + value;
    }
  }

  interface DeprecatedRenamedParameterReader {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  static class DeprecatedRenamedParameterReaderImpl implements DeprecatedRenamedParameterReader {

    @Deprecated
    @Override
    public String load(String value) {
      return "impl-" + value;
    }
  }

  @Test
  void parameterNamesComeFromTheAnnotatedMethod() {
    assertThat(
      harness
        .<RenamedParameterReader>jdkProxy(new RenamedParameterReaderImpl(), RenamedParameterReader.class)
        .load("42")
    ).isEqualTo("impl-42");
    assertThat(lastKey.get()).isEqualTo("users:42:load:RenamedParameterReaderImpl");

    assertThat(
      harness
        .<DeprecatedRenamedParameterReader>jdkProxy(
          new DeprecatedRenamedParameterReaderImpl(),
          DeprecatedRenamedParameterReader.class
        )
        .load("42")
    ).isEqualTo("impl-42");
    assertThat(lastKey.get()).isEqualTo("users:42");
  }

  interface CommonView {
    String load(String id);
  }

  interface AnnotatedCommonView extends CommonView {
    @Override
    @ZetaCached(key = "'annotated:' + (#id)")
    String load(String id);
  }

  interface PlainCommonView extends CommonView {
    @Override
    String load(String id);
  }

  interface OtherAnnotatedCommonView extends CommonView {
    @Override
    @ZetaCached(key = "'other:' + (#id)")
    String load(String id);
  }

  interface SameAnnotatedCommonView extends CommonView {
    @Override
    @ZetaCached(key = "'annotated:' + (#id)")
    String load(String id);
  }

  static class CommonViewImpl implements AnnotatedCommonView, PlainCommonView {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  static class ConflictingCommonViewImpl implements AnnotatedCommonView, OtherAnnotatedCommonView {

    @Override
    public String load(String id) {
      return id;
    }
  }

  static class SameCommonViewImpl implements AnnotatedCommonView, SameAnnotatedCommonView {

    @Override
    public String load(String id) {
      return id;
    }
  }

  @Test
  void siblingsUnderCommonParentResolveAgreeOrConflict() throws NoSuchMethodException {
    Method common = CommonView.class.getMethod("load", String.class);

    CommonView single = harness.jdkProxy(new CommonViewImpl(), AnnotatedCommonView.class, PlainCommonView.class);
    assertThat(resolver.matches(common, single.getClass())).isTrue();
    assertThat(single.load("42")).isEqualTo("impl-42");
    assertThat(lastKey.get()).isEqualTo("annotated:42");

    CommonView conflict = harness.jdkProxy(
      new ConflictingCommonViewImpl(),
      AnnotatedCommonView.class,
      OtherAnnotatedCommonView.class
    );
    assertThatThrownBy(() -> resolver.matches(common, conflict.getClass()))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("conflicting @ZetaCached")
      .hasMessageContaining("annotated")
      .hasMessageContaining("other");

    CommonView agreed = harness.jdkProxy(
      new SameCommonViewImpl(),
      AnnotatedCommonView.class,
      SameAnnotatedCommonView.class
    );
    assertThat(resolver.matches(common, agreed.getClass())).isTrue();
  }

  interface ParentView {
    @ZetaCached(key = "'parent:' + (#p0)")
    String load(String id);
  }

  interface ChildView extends ParentView {
    @Override
    @ZetaCached(key = "'child:' + (#p0)")
    String load(String id);
  }

  static class ChildViewImpl implements ChildView {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  void proxyExposingChildAndParentKeepsChildPlan() {
    ChildView service = harness.jdkProxy(new ChildViewImpl(), ChildView.class, ParentView.class);
    assertThat(service.load("7")).isEqualTo("impl-7");
    assertThat(lastKey.get()).isEqualTo("child:7");
  }
}
