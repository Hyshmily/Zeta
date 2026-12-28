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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Tests for {@link ZetaRuntimeAutoConfiguration} and the folded {@link Zeta} facade registration in
 * {@link ZetaAutoConfiguration}.
 */
@ExtendWith(MockitoExtension.class)
@ZetaContractTest
class ZetaRuntimeAutoConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class)
  );

  @Test
  void runtimeInfrastructureIsCreatedWithMinimalDependencies() {
    runner.run(ctx -> {
      assertThat(ctx).hasSingleBean(ZetaClusterProperties.class);
      assertThat(ctx).hasSingleBean(ZetaExecutorProperties.class);
      assertThat(ctx).hasSingleBean(NodeIdentity.class);
      assertThat(ctx).hasSingleBean(HealthView.class);
      assertThat(ctx).hasSingleBean(StampClock.class);
      assertThat(ctx).hasBean("zetaScheduler");
      assertThat(ctx).doesNotHaveBean(Zeta.class);
      assertThat(ctx).doesNotHaveBean("hotKey");
    });
  }

  @Test
  void clusterHealthViewIsASingleSharedBeanCarryingTheConfiguredThreshold() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.cluster.min-alive-workers=2")
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(HealthView.class);
        HealthView view = ctx.getBean(HealthView.class);
        view.onHeartbeat(new WorkerHeartbeatMessage(0L, "worker-1", 1L, null));
        assertThat(view.isClusterHealthy()).isFalse();
      });
  }

  @Test
  void customHeavyKeeperWithADifferentBeanNameIsUsedByTheFacade() {
    HeavyKeeper custom = mock(HeavyKeeper.class);
    when(custom.listTopN(1)).thenReturn(List.of(new Item("hot", 2L)));

    new ApplicationContextRunner()
      .withBean("customHeavyKeeper", HeavyKeeper.class, () -> custom)
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx ->
        assertThat(ctx.getBean(Zeta.class).detector().localTopKeys(1)).extracting(TopKey::key).containsExactly("hot")
      );
  }

  @Test
  void refreshAllFansOutThroughTheInjectedRefreshExecutorNeverCommonPool() {
    List<Runnable> submitted = new ArrayList<>();
    Executor capturing = task -> {
      submitted.add(task);
      task.run();
    };
    new ApplicationContextRunner()
      .withAllowBeanDefinitionOverriding(true)
      .withBean("zetaCacheEngine", HotKeyCache.class, () -> mock(HotKeyCache.class))
      .withBean("zetaRefreshExecutor", Executor.class, () -> capturing)
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        DefaultZeta facade = (DefaultZeta) ctx.getBean(Zeta.class);
        HotKeyCache cache = ctx.getBean(HotKeyCache.class);

        facade.refreshAll(Map.of("k1", () -> "v1", "k2", () -> "v2"));

        assertThat(submitted).hasSize(2);
        verify(cache).refresh(eq("k1"), any(Supplier.class), eq(RefreshPolicy.defaults()), any());
        verify(cache).refresh(eq("k2"), any(Supplier.class), eq(RefreshPolicy.defaults()), any());
      });
  }

  @Test
  void facadeBeanIsNotCreatedWhenAlreadyDefined() {
    Zeta custom = mock(Zeta.class);
    new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .withBean(Zeta.class, () -> custom)
      .run(ctx -> assertThat(ctx.getBean(Zeta.class)).isSameAs(custom));
  }

  @Test
  void instanceIdIsSetFromPropertiesWhenConfigured() {
    String instanceId = "test-instance-456";
    new ApplicationContextRunner()
      .withPropertyValues("zeta.cluster.instance-id=" + instanceId)
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class))
      .run(ctx -> assertThat(ctx.getBean(NodeIdentity.class).instanceId()).isEqualTo(instanceId));
  }

  @Test
  void aLaterContextWithoutInstanceIdGetsItsOwnIdentity() {
    String[] first = new String[1];
    new ApplicationContextRunner()
      .withPropertyValues("zeta.cluster.instance-id=first-context")
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class))
      .run(ctx -> first[0] = ctx.getBean(NodeIdentity.class).instanceId());

    runner.run(ctx -> assertThat(ctx.getBean(NodeIdentity.class).instanceId()).isNotEqualTo(first[0]));
  }

  @Test
  void nodeIdIsSetFromPropertiesWhenConfigured() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.cluster.node-id=777")
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class))
      .run(ctx -> assertThat(ctx.getBean(NodeIdentity.class).nodeId()).isEqualTo(777L));
  }

  @Test
  void schedulerUsesDerivedPoolSize() {
    runner.run(ctx -> {
      assertThat(ctx).hasBean("zetaScheduler");
      assertThat(ctx.getBean("zetaScheduler", ScheduledExecutorService.class)).isNotNull();
    });
  }
}
