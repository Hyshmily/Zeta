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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.core.ResolvableType;

/** Tests tick scheduling, cancellation, failure containment, and maintenance delegation in {@link ZetaSchedulingAutoConfiguration}. */
@ZetaUnitTest
class ZetaSchedulingAutoConfigurationTest {

  private static DefaultListableBeanFactory emptyFactory() {
    return new DefaultListableBeanFactory();
  }

  private static <T> ObjectProvider<T> providerOf(Class<T> type, T bean) {
    DefaultListableBeanFactory factory = new DefaultListableBeanFactory();
    factory.registerSingleton(type.getSimpleName(), bean);
    return factory.getBeanProvider(type);
  }

  @SuppressWarnings("unchecked")
  @Test
  void schedulesTicksCancelsOnDestroyAndRunsMaintenanceTargets() {
    TopK topK = mock(TopK.class);
    BlockingQueue<Item> expelled = new ArrayBlockingQueue<>(4);
    expelled.add(new Item("hot:1", 9L));
    when(topK.expelled()).thenReturn(expelled);

    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    ScheduledFuture<?> future = mock(ScheduledFuture.class);
    List<Runnable> ticks = new ArrayList<>();
    when(scheduler.scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class))).thenAnswer(
      inv -> {
        ticks.add(inv.getArgument(0));
        return future;
      }
    );

    Cache<String, CacheEntry> l1 = mock(Cache.class);
    HeatDirectory heatDirectory = mock(HeatDirectory.class);
    KeepWarm keepWarm = mock(KeepWarm.class);
    WorkerListener workerListener = mock(WorkerListener.class);

    DefaultListableBeanFactory l1Factory = new DefaultListableBeanFactory();
    l1Factory.registerSingleton("zetaCache", l1);

    ZetaSchedulingAutoConfiguration config = new ZetaSchedulingAutoConfiguration(
      providerOf(TopK.class, topK),
      scheduler,
      (ObjectProvider<Cache<String, CacheEntry>>) (ObjectProvider<?>) l1Factory.getBeanProvider(Cache.class),
      providerOf(HeatDirectory.class, heatDirectory),
      providerOf(KeepWarm.class, keepWarm),
      providerOf(WorkerListener.class, workerListener),
      emptyFactory().getBeanProvider(ZetaErrorListener.class)
    );

    config.scheduleTasks();
    assertThat(ticks).hasSize(3);

    ticks.forEach(Runnable::run);
    verify(topK).fading();
    assertThat(expelled).isEmpty();
    verify(l1).cleanUp();
    verify(heatDirectory).cleanUp();
    verify(workerListener).maintain();
    verify(keepWarm).cleanUp();

    config.cancelTasks();
    verify(future, times(3)).cancel(false);
  }

  @Test
  void skipsMaintenanceTickWhenNoOptionalCollaboratorsExistAndRethrowsVirtualMachineError() {
    TopK topK = mock(TopK.class);
    when(topK.expelled()).thenReturn(new ArrayBlockingQueue<>(2));
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    List<Runnable> ticks = new ArrayList<>();
    when(scheduler.scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class))).thenAnswer(
      inv -> {
        ticks.add(inv.getArgument(0));
        return mock(ScheduledFuture.class);
      }
    );

    ZetaSchedulingAutoConfiguration config = new ZetaSchedulingAutoConfiguration(
      providerOf(TopK.class, topK),
      scheduler,
      (ObjectProvider<Cache<String, CacheEntry>>) (ObjectProvider<?>) emptyFactory().getBeanProvider(
        ResolvableType.forClassWithGenerics(Cache.class, String.class, CacheEntry.class)
      ),
      emptyFactory().getBeanProvider(HeatDirectory.class),
      emptyFactory().getBeanProvider(KeepWarm.class),
      emptyFactory().getBeanProvider(WorkerListener.class),
      emptyFactory().getBeanProvider(ZetaErrorListener.class)
    );

    config.scheduleTasks();
    assertThat(ticks).hasSize(2);

    Mockito.doThrow(new RuntimeException("transient")).when(topK).fading();
    ticks.get(0).run();

    Mockito.doThrow(new OutOfMemoryError("fatal")).when(topK).fading();
    assertThatThrownBy(() -> ticks.get(0).run()).isInstanceOf(OutOfMemoryError.class);
  }

  @SuppressWarnings("unchecked")
  @Test
  void schedulesCleanupEvenWithoutTopK() {
    Cache<String, CacheEntry> l1 = mock(Cache.class);
    KeepWarm keepWarm = mock(KeepWarm.class);
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    List<Runnable> ticks = new ArrayList<>();
    when(scheduler.scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class))).thenAnswer(
      inv -> {
        ticks.add(inv.getArgument(0));
        return mock(ScheduledFuture.class);
      }
    );

    DefaultListableBeanFactory cacheFactory = new DefaultListableBeanFactory();
    cacheFactory.registerSingleton("zetaCache", l1);
    ZetaSchedulingAutoConfiguration cleanup = new ZetaSchedulingAutoConfiguration(
      emptyFactory().getBeanProvider(TopK.class),
      scheduler,
      (ObjectProvider<Cache<String, CacheEntry>>) (ObjectProvider<?>) cacheFactory.getBeanProvider(Cache.class),
      emptyFactory().getBeanProvider(HeatDirectory.class),
      providerOf(KeepWarm.class, keepWarm),
      emptyFactory().getBeanProvider(WorkerListener.class),
      emptyFactory().getBeanProvider(ZetaErrorListener.class)
    );

    cleanup.scheduleTasks();
    assertThat(ticks).hasSize(1);
    ticks.get(0).run();
    verify(l1).cleanUp();
    verify(keepWarm).cleanUp();
    cleanup.cancelTasks();
  }
}
