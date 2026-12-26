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
package io.github.hyshmily.zeta.testkit;

import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.random.RandomGenerator;
import org.jspecify.annotations.Nullable;

/**
 * Deterministic in-memory cluster connecting 2–4 real {@link ZetaFixture} nodes with injectable
 * duplicate delivery and reordering.
 */
public final class InMemoryMesh implements AutoCloseable {

  private static final int MIN_NODES = 2;
  private static final int MAX_NODES = 4;
  private static final int MAX_DELIVERY_STEPS = 10_000;

  private final AtomicBoolean closed = new AtomicBoolean();
  private final List<PendingDelivery> pending = new ArrayList<>();
  private final double duplicateProbability;
  private final List<ZetaFixture> nodes;
  private final RandomGenerator random;
  private final boolean reorder;

  private InMemoryMesh(Builder builder) {
    this.random = builder.random;
    this.reorder = builder.reorder;
    this.duplicateProbability = builder.duplicateProbability;

    List<ZetaFixture> created = new ArrayList<>(builder.nodeCount);
    for (int index = 0; index < builder.nodeCount; index++) {
      int nodeIndex = index;
      String instanceId = "node-" + index;
      ZetaFixture.Builder fixtureBuilder = ZetaFixture.builder()
        .appName(builder.appName)
        .instanceId(instanceId)
        .nodeId(index)
        .policies(registry -> builder.policyConfigurer.accept(instanceId, registry));
      if (builder.clock != null) {
        fixtureBuilder.clock(builder.clock);
      }
      ZetaFixture fixture = fixtureBuilder.build();
      fixture.clusterHealth().onHeartbeat(new WorkerHeartbeatMessage(1L, builder.workerId, 1L, builder.appName));
      fixture.syncSink().onSend(frame -> enqueueSyncFrom(nodeIndex, frame));
      created.add(fixture);
    }
    this.nodes = List.copyOf(created);
  }

  public static Builder builder() {
    return new Builder();
  }

  public ZetaFixture node(int index) {
    return nodes.get(requireNodeIndex(index));
  }

  public int size() {
    return nodes.size();
  }

  public void routeDecision(WireFrame decisionFrame) {
    Objects.requireNonNull(decisionFrame);
    for (int i = 0; i < nodes.size(); i++) {
      enqueue(i, DeliveryKind.DECISION, decisionFrame);
    }
  }

  public void routeDecision(int targetNode, WireFrame decisionFrame) {
    Objects.requireNonNull(decisionFrame);
    enqueue(requireNodeIndex(targetNode), DeliveryKind.DECISION, decisionFrame);
  }

  /** Delivers all pending frames (shuffled deterministically when reordering is enabled) and drains all nodes. */
  public int deliverAll() {
    int delivered = 0;
    while (delivered < MAX_DELIVERY_STEPS) {
      List<PendingDelivery> batch;
      synchronized (pending) {
        if (pending.isEmpty()) {
          break;
        }
        batch = new ArrayList<>(pending);
        pending.clear();
      }
      if (reorder && batch.size() > 1) {
        shuffle(batch);
      }
      for (PendingDelivery delivery : batch) {
        applyDelivery(delivery);
        delivered++;
      }
    }
    for (ZetaFixture node : nodes) {
      node.drainTasks();
    }
    return delivered;
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    for (ZetaFixture node : nodes) {
      node.close();
    }
  }

  private int enqueueSyncFrom(int senderIndex, WireFrame frame) {
    int accepted = 0;
    for (int target = 0; target < nodes.size(); target++) {
      if (target != senderIndex) {
        enqueue(target, DeliveryKind.SYNC, frame);
        accepted++;
      }
    }
    return accepted;
  }

  private void enqueue(int toIndex, DeliveryKind kind, WireFrame frame) {
    synchronized (pending) {
      pending.add(new PendingDelivery(toIndex, kind, frame));
      if (duplicateProbability > 0.0d && random.nextDouble() < duplicateProbability) {
        pending.add(new PendingDelivery(toIndex, kind, frame));
      }
    }
  }

  private void applyDelivery(PendingDelivery delivery) {
    ZetaFixture target = nodes.get(delivery.toIndex);
    switch (delivery.kind) {
      case SYNC -> target.syncListener().onFrame(delivery.frame);
      case DECISION -> target.workerListener().onFrame(delivery.frame);
    }
    target.drainTasks();
  }

  private void shuffle(List<PendingDelivery> batch) {
    for (int i = batch.size() - 1; i > 0; i--) {
      Collections.swap(batch, i, random.nextInt(i + 1));
    }
  }

  private int requireNodeIndex(int index) {
    if (index < 0 || index >= nodes.size()) {
      throw new IndexOutOfBoundsException("node index out of range 0.." + (nodes.size() - 1) + ": " + index);
    }
    return index;
  }

  private enum DeliveryKind {
    SYNC,
    DECISION,
  }

  private record PendingDelivery(int toIndex, DeliveryKind kind, WireFrame frame) {}

  public static final class Builder {

    private BiConsumer<String, KeyPolicyRegistry> policyConfigurer = (nodeId, registry) -> {};
    private RandomGenerator random = new SplittableRandom(0L);
    private @Nullable VirtualClock clock;
    private double duplicateProbability;
    private String workerId = "worker-1";
    private final String appName = "test-app";
    private boolean reorder;
    private int nodeCount = 2;

    private Builder() {}

    public Builder nodeCount(int nodeCount) {
      if (nodeCount < MIN_NODES || nodeCount > MAX_NODES) {
        throw new IllegalArgumentException(
          "nodeCount must be in [" + MIN_NODES + ", " + MAX_NODES + "], got " + nodeCount
        );
      }
      this.nodeCount = nodeCount;
      return this;
    }

    public Builder workerId(String workerId) {
      this.workerId = Objects.requireNonNull(workerId);
      return this;
    }

    public Builder clock(VirtualClock clock) {
      this.clock = Objects.requireNonNull(clock);
      return this;
    }

    public Builder random(RandomGenerator random) {
      this.random = Objects.requireNonNull(random);
      return this;
    }

    public Builder duplicateProbability(double duplicateProbability) {
      if (Double.isNaN(duplicateProbability) || duplicateProbability < 0.0d || duplicateProbability > 1.0d) {
        throw new IllegalArgumentException("duplicateProbability must be in [0.0, 1.0], got " + duplicateProbability);
      }
      this.duplicateProbability = duplicateProbability;
      return this;
    }

    public Builder reorder(boolean reorder) {
      this.reorder = reorder;
      return this;
    }

    public Builder policies(BiConsumer<String, KeyPolicyRegistry> configurer) {
      this.policyConfigurer = Objects.requireNonNull(configurer);
      return this;
    }

    public InMemoryMesh build() {
      return new InMemoryMesh(this);
    }
  }
}
