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
package io.github.hyshmily.zeta.sync.local;

import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * One granted sync batch, classified by the operation family it carries.
 *
 * <p>The ordered dispatcher hands every queued event of one key (or of the clear channel) to the
 * framework together. A value batch is reduced so only the highest-version event can be observed
 * after the batch: a superseded REFRESH never runs the loader, and a superseded INVALIDATE never
 * takes the bin lock. A clear batch keeps every event: each table-wide or prefix watermark affects
 * a different key set.
 *
 * <p>{@link Value#covered()} lists every single-key event the winner superseded — REFRESH and
 * INVALIDATE; the framework reports each through {@link SyncHook#onSkipped} with
 * {@link SyncSkipReason#COVERED_BY_NEWER_EVENT}, so every event still receives one terminal
 * callback. {@link Value#coveredInvalidate()} is the highest-version INVALIDATE the winner covered:
 * a value fallback that has to evict still hard-removes a cluster-hot entry, because the covered
 * removal already condemned that value, and a winning value event the policy refuses still leaves
 * the covered removal to apply.
 */
@Internal
public sealed interface Batch permits Batch.Value, Batch.Clear {
  /**
   * A single-key batch: REFRESH or INVALIDATE, reduced to one effective event. The winner and its
   * covered events already account for every granted event, so the batch keeps no third copy of the
   * list.
   *
   * @param winner            the highest-version event, always a single-key event
   * @param covered           the superseded single-key events
   * @param coveredInvalidate the highest superseded INVALIDATE, or {@code null}
   */
  record Value(SyncEvent winner, List<SyncEvent> covered, @Nullable SyncEvent coveredInvalidate) implements Batch {
    /**
     * Whether a load-failure fallback may soft-expire a Worker-managed entry. A batch that carried
     * an explicit INVALIDATE — whether the winner or a covered event — must hard-remove it instead.
     *
     * @return {@code true} when no INVALIDATE participated in the batch
     */
    public boolean allowSoftExpire() {
      return coveredInvalidate == null && winner.type() != SyncType.INVALIDATE;
    }
  }

  /**
   * A clear batch: every event is a table-wide or prefix clear. The context applies the whole list
   * in one sweep, so the batch carries no winner.
   *
   * @param events the granted clear events, in submission order
   */
  record Clear(List<SyncEvent> events) implements Batch {}

  /**
   * Reduces a granted batch to its effective shape. This is the only constructor of a reduced
   * batch, and its input is homogeneous by construction: the ordered dispatcher routes the clear
   * family to its own channel and every other event to its key's channel, so a clear list holds
   * only clears and a value list holds only single-key events.
   *
   * <p>A higher version always wins; at the same version INVALIDATE outranks REFRESH, because a
   * removal must not be re-populated by a reload at the same stamp. A clear batch keeps every
   * event: each table-wide or prefix watermark affects a different key set, and the context applies
   * them in one sweep.
   *
   * @param events the granted batch, in submission order; never empty
   * @return the reduced batch
   */
  static Batch reduce(List<SyncEvent> events) {
    SyncEvent first = events.get(0);
    if (first.isClear()) {
      return new Clear(events);
    }

    int size = events.size();
    if (size == 1) {
      return new Value(first, List.of(), null);
    }

    SyncEvent winner = first;
    SyncEvent coveredInvalidate = null;
    List<SyncEvent> covered = new ArrayList<>(size - 1);
    for (int i = 1; i < size; i++) {
      SyncEvent candidate = events.get(i);
      SyncEvent loser;
      if (outranks(candidate, winner)) {
        loser = winner;
        winner = candidate;
      } else {
        loser = candidate;
      }
      // Every covered event keeps its own terminal callback; the highest covered INVALIDATE also
      // supplies the value-path fallback removal and forbids soft expiry.
      covered.add(loser);
      if (
        loser.type() == SyncType.INVALIDATE &&
        (coveredInvalidate == null || loser.version() > coveredInvalidate.version())
      ) {
        coveredInvalidate = loser;
      }
    }
    return new Value(winner, covered, coveredInvalidate);
  }

  /**
   * Whether {@code candidate} replaces {@code current} as the batch winner. Version dominates; an
   * equal version is broken by sync-type priority so a control event with the same stamp wins
   * deterministically rather than by arrival order. Strict comparison on priority keeps the first
   * of two equal-priority events as the winner.
   */
  private static boolean outranks(SyncEvent candidate, SyncEvent current) {
    return candidate.version() != current.version()
      ? candidate.version() > current.version()
      : candidate.type().priority() > current.type().priority();
  }
}
