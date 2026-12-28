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

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.util.executor.BoundedVirtualExecutor;
import io.github.hyshmily.zeta.util.executor.ElasticThreadPool;
import io.github.hyshmily.zeta.util.executor.VirtualThreads;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Tests auto-detected virtual-thread vs platform-thread executor wiring in {@link ZetaAutoConfiguration}. */
@ZetaContractTest
class ZetaExecutorModeTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class)
  );

  @Test
  void autoDetectsVirtualThreadsAndRespectsSpringVirtualThreadsFlag() {
    runner.run(ctx -> {
      Class<?> expected = VirtualThreads.supportsUnpinnedMonitors()
        ? BoundedVirtualExecutor.class
        : ElasticThreadPool.class;
      assertThat(ctx.getBean("zetaRefreshExecutor")).isInstanceOf(expected);
      assertThat(ctx.getBean("zetaLoadExecutor")).isInstanceOf(expected);
      assertThat(ctx.getBean("zetaPeerRefreshExecutor")).isInstanceOf(expected);
      assertThat(ctx.getBean("zetaSendExecutor")).isInstanceOf(expected);
    });

    runner
      .withPropertyValues("spring.threads.virtual.enabled=false")
      .run(ctx -> assertThat(ctx.getBean("zetaLoadExecutor")).isInstanceOf(ElasticThreadPool.class));

    if (VirtualThreads.isSupported()) {
      runner
        .withPropertyValues("spring.threads.virtual.enabled=true")
        .run(ctx -> {
          assertThat(ctx.getBean("zetaRefreshExecutor")).isInstanceOf(BoundedVirtualExecutor.class);
          assertThat(ctx.getBean("zetaLoadExecutor")).isInstanceOf(BoundedVirtualExecutor.class);
          assertThat(ctx.getBean("zetaPeerRefreshExecutor")).isInstanceOf(BoundedVirtualExecutor.class);
          assertThat(ctx.getBean("zetaSendExecutor")).isInstanceOf(BoundedVirtualExecutor.class);
        });
    }
  }
}
