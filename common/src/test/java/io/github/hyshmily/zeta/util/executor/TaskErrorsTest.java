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
package io.github.hyshmily.zeta.util.executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link TaskErrors}: listener routing, the never-throw guarantee (including a listener
 * that fails), context forwarding, and ordered fan-out composition with per-listener isolation.
 */
@ZetaContractTest
class TaskErrorsTest {

  @Test
  void noListener_shouldFallbackToWarnLog_withoutThrowing() {
    assertThatCode(() -> TaskErrors.report(null, "ctx", new IllegalStateException("boom"))).doesNotThrowAnyException();
  }

  @Test
  void nullThrowable_shouldBeNoOp() {
    List<Throwable> seen = new ArrayList<>();
    TaskErrors.report((context, error) -> seen.add(error), "ctx", null);

    assertThat(seen).isEmpty();
  }

  @Test
  void listener_shouldReceiveContextAndThrowable() {
    AtomicReference<String> context = new AtomicReference<>();
    AtomicReference<Throwable> error = new AtomicReference<>();
    IllegalStateException boom = new IllegalStateException("boom");
    TaskErrors.report(
      (ctx, err) -> {
        context.set(ctx);
        error.set(err);
      },
      "scheduler tick",
      boom
    );

    assertThat(context).hasValue("scheduler tick");
    assertThat(error).hasValue(boom);
  }

  @Test
  void throwingListener_shouldNotPropagate() {
    assertThatCode(() ->
      TaskErrors.report(
        (context, error) -> {
          throw new IllegalStateException("listener is broken");
        },
        "ctx",
        new IllegalStateException("boom")
      )
    ).doesNotThrowAnyException();
  }

  @Test
  void throwingListener_shouldAttachOriginalAsSuppressed() {
    IllegalStateException listenerFailure = new IllegalStateException("listener is broken");
    IllegalStateException original = new IllegalStateException("boom");

    TaskErrors.report(
      (context, error) -> {
        throw listenerFailure;
      },
      "ctx",
      original
    );

    assertThat(listenerFailure.getSuppressed()).containsExactly(original);
  }

  @Test
  void listenerRethrowingOriginal_shouldNotSelfSuppress() {
    IllegalStateException original = new IllegalStateException("boom");

    assertThatCode(() ->
      TaskErrors.report(
        (context, error) -> {
          throw (IllegalStateException) error;
        },
        "ctx",
        original
      )
    ).doesNotThrowAnyException();
    assertThat(original.getSuppressed()).isEmpty();
  }

  @Test
  void composeEmpty_shouldReturnNullAndSingleListenerShouldPassThrough() {
    assertThat(TaskErrors.compose(List.of())).isNull();

    ZetaErrorListener sole = (context, error) -> {};
    assertThat(TaskErrors.compose(List.of(sole))).isSameAs(sole);
  }

  @Test
  void composedListeners_shouldAllRunInOrderAndIsolateFailures() {
    List<String> order = new ArrayList<>();
    IllegalStateException failure = new IllegalStateException("first listener broke");
    ZetaErrorListener listener = TaskErrors.compose(
      List.of(
        (context, error) -> {
          order.add("first:" + context);
          throw failure;
        },
        (context, error) -> order.add("second:" + error.getMessage())
      )
    );

    IllegalStateException original = new IllegalStateException("boom");
    TaskErrors.report(listener, "dispatch", original);

    assertThat(order).containsExactly("first:dispatch", "second:boom");
    assertThat(failure.getSuppressed()).containsExactly(original);
  }
}
