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
package io.github.hyshmily.zeta.sync.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.heat.CoolContext;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.HeatContextFactory;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.HeatListener;
import io.github.hyshmily.zeta.heat.HeatListener.CoolEvent;
import io.github.hyshmily.zeta.heat.HeatListener.HotEvent;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.heat.HotContext;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pins same-node batch folding and callback order across {@link WorkerListener#onFrame}. */
@ZetaUnitTest
@DisplayName("worker batch fold")
class WorkerListenerBatchFoldTest {

  private static final String KEY = "users:u-1";
  private static final String NODE = "worker-1";
  private static final String APP = "app";

  private static WorkerDecision decision(long version, boolean hot) {
    return decision(version, hot, 1L);
  }

  private static WorkerDecision decision(long version, boolean hot, long epoch) {
    return new WorkerDecision(
      KEY,
      hot ? DecisionStamp.hot(version, NODE, epoch) : DecisionStamp.cool(version, NODE, epoch),
      version
    );
  }

  private static WorkerListener listener(
    ManualScheduledExecutor scheduler,
    HeatPolicy handler,
    List<HeatListener> observers
  ) {
    HeatContextFactory contexts = new HeatContextFactory() {
      @Override
      public HotContext hot(
        WorkerDecision decision,
        boolean newlyHot,
        HeatLease lease,
        HeatLease replacedLease,
        boolean fromSnapshot
      ) {
        HotContext context = mock(HotContext.class);
        when(context.decision()).thenReturn(decision);
        when(context.newlyHot()).thenReturn(newlyHot);
        when(context.fromSnapshot()).thenReturn(fromSnapshot);
        return context;
      }

      @Override
      public CoolContext cool(
        WorkerDecision decision,
        HeatLease endedLease,
        HeatLease.EndReason endReason,
        boolean fromSnapshot
      ) {
        CoolContext context = mock(CoolContext.class);
        when(context.decision()).thenReturn(decision);
        when(context.fromSnapshot()).thenReturn(fromSnapshot);
        return context;
      }
    };
    DecisionProperties properties = new DecisionProperties();
    properties.setJitter(Duration.ofMillis(50));
    return new WorkerListener(
      properties,
      scheduler,
      new HeatDirectory(1_000, 60_000L, Runnable::run, null, null),
      handler,
      observers,
      contexts,
      null,
      APP
    );
  }

  private static void dispatch(WorkerListener listener, ManualScheduledExecutor scheduler, List<WorkerDecision> batch) {
    for (WorkerDecision decision : batch) {
      DecisionStamp stamp = decision.stamp();
      listener.onFrame(
        WireCodec.encodeDecision(
          decision.key(),
          decision.isHot() ? DecisionKind.HOT : DecisionKind.COOL,
          stamp.version(),
          stamp.epoch(),
          1L,
          stamp.nodeId(),
          APP
        )
      );
    }
    scheduler.runAllPending();
  }

  private static final class RecordingHandler implements HeatPolicy {

    private final List<Long> versions = new ArrayList<>();

    @Override
    public void onHot(HotContext context) {
      versions.add(context.decision().stamp().version());
    }

    @Override
    public void onCool(CoolContext context) {
      versions.add(context.decision().stamp().version());
    }
  }

  @Test
  void aCoolAfterAHotAfterACool_shouldApplyOneCool() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    RecordingHandler handler = new RecordingHandler();
    WorkerListener listener = listener(scheduler, handler, List.of());

    dispatch(listener, scheduler, List.of(decision(2L, false), decision(3L, true), decision(4L, false)));

    assertThat(handler.versions).containsExactly(4L);
    listener.destroy();
  }

  @Test
  void aHotFollowedByACool_shouldApplyTheCoolWithoutAHot() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    RecordingHandler handler = new RecordingHandler();
    WorkerListener listener = listener(scheduler, handler, List.of());

    dispatch(listener, scheduler, List.of(decision(1L, true), decision(2L, false)));

    assertThat(handler.versions).containsExactly(2L);
    listener.destroy();
  }

  @Test
  void aCoolFollowedByAHot_shouldApplyBothInOrder() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    RecordingHandler handler = new RecordingHandler();
    WorkerListener listener = listener(scheduler, handler, List.of());

    dispatch(listener, scheduler, List.of(decision(1L, false), decision(2L, true)));

    assertThat(handler.versions).containsExactly(1L, 2L);
    listener.destroy();
  }

  @Test
  void aRunOfHot_shouldApplyTheNewestAndItsFollowingCool() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    RecordingHandler handler = new RecordingHandler();
    WorkerListener listener = listener(scheduler, handler, List.of());

    dispatch(listener, scheduler, List.of(decision(1L, true), decision(2L, true), decision(3L, false)));

    assertThat(handler.versions).containsExactly(3L);
    listener.destroy();
  }

  @Test
  void aBatchMixingTwoIncarnationsOfOneNode_shouldNotFoldAcrossEpochs() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    RecordingHandler handler = new RecordingHandler();
    WorkerListener listener = listener(scheduler, handler, List.of());

    dispatch(listener, scheduler, List.of(decision(2L, true, 1L), decision(1L, false, 2L)));

    assertThat(handler.versions).containsExactly(2L, 1L);
    listener.destroy();
  }

  @Test
  void aGrantOverADeadLease_shouldEndItBeforeTheNewHot() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    List<String> events = new ArrayList<>();
    HeatListener observer = new HeatListener() {
      @Override
      public void onHot(HotEvent event) {
        events.add("HOT:" + event.stamp().epoch());
      }

      @Override
      public void onCool(CoolEvent event) {
        events.add("COOL:" + event.stamp().epoch() + ":" + event.reason());
      }
    };
    WorkerListener listener = listener(scheduler, new RecordingHandler(), List.of(observer));

    dispatch(listener, scheduler, List.of(decision(1L, true, 1L)));
    dispatch(listener, scheduler, List.of(decision(2L, true, 2L)));

    assertThat(events).containsExactly("HOT:1", "COOL:1:INCARNATION_DEAD", "HOT:2");
    listener.destroy();
  }
}
