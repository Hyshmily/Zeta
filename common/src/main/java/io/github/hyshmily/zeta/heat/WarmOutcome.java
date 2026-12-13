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
package io.github.hyshmily.zeta.heat;

import io.github.hyshmily.zeta.util.Internal;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * The terminal state of one background warming request: a prewarm, a renewal or an admitted
 * store. One closed set for the whole warming plane, so a {@link HotKeyHandler} branches on the
 * outcome instead of re-deriving the framework's gates (and drifting from them), and never has to
 * catch an exception to learn that a load was refused.
 *
 * <p><b>No allocation on the refusal paths.</b> Every constant caches its own completed
 * {@link CompletionStage} — the JDK's immutable minimal stage, not a mutable
 * {@code CompletableFuture} — so the gates that answer synchronously (a live resident, a closed
 * global switch, a saturated limiter) hand back one of these instead of building a future per call.
 * A mutable future on a public SPI would let any caller {@code obtrudeValue} the shared constant
 * and poison the answer every other caller receives.
 *
 * <p><b>What a caller may conclude.</b> {@link #applied()} is true for exactly one constant:
 * {@link #STORED} is the only outcome that wrote or refreshed L1. Every other outcome left the
 * table as it was, and each names a different reason so an operator can tell "there was nothing to
 * do" ({@link #ALREADY_RESIDENT}, {@link #ABSENT_OR_EXPIRED}) from "the framework refused"
 * ({@link #DISABLED}, {@link #NO_LOADER}, {@link #TRIGGER_REJECTED}) from
 * "the load did not produce a storable value" ({@link #EMPTY}, {@link #DECLINED}, {@link #FAILED},
 * {@link #TIMEOUT}) from "a newer fact won" ({@link #SUPERSEDED}) and "no capacity right now"
 * ({@link #SATURATED}, {@link #BREAKER_OPEN}).
 *
 * <pre>{@code
 * zeta.warm().prewarm("users:42").thenAccept(outcome -> {
 *   // Exclusive classification for metric tags or dashboards (exactly one value per outcome):
 *   meters.counter("app.warm", "category", outcome.category().name()).increment();
 *
 *   // Overlapping predicates for control-flow branching:
 *   if (outcome.isResident()) {
 *     log.debug("key is now resident (applied={})", outcome.applied());
 *   } else if (outcome.isSuppressed()) {
 *     log.debug("warming suppressed ({}); may retry later", outcome);
 *   } else if (outcome.isRefusedByPolicy()) {
 *     log.debug("warming refused by policy ({}); retrying will not help", outcome);
 *   }
 * });
 * }</pre>
 */
public enum WarmOutcome {
  /** The loaded value was written to L1: the one applied outcome. */
  STORED(true, Category.APPLIED),
  /** A live resident already exists, so nothing was loaded. */
  ALREADY_RESIDENT(false, Category.NOOP),
  /** No servable resident exists for the renewal, so there was nothing to re-arm. */
  ABSENT_OR_EXPIRED(false, Category.NOOP),
  /** {@code zeta.local.warm.enabled = false}. */
  DISABLED(false, Category.REFUSED),
  /** The resolved key policy declares no background loader. */
  NO_LOADER(false, Category.REFUSED),
  /** The key's prewarm trigger does not accept the key. */
  TRIGGER_REJECTED(false, Category.REFUSED),
  /** The background limiter or the executor had no capacity. */
  SATURATED(false, Category.UNAVAILABLE),
  /** The key's circuit breaker denied the load, so the source was never called. */
  BREAKER_OPEN(false, Category.UNAVAILABLE),
  /** A tombstone, a newer resident or a soft settlement outran this request. */
  SUPERSEDED(false, Category.SUPERSEDED),
  /** The source returned no value. */
  EMPTY(false, Category.NOT_STORED),
  /** The loader's {@code isCacheable} declined the loaded value. */
  DECLINED(false, Category.NOT_STORED),
  /** The load exceeded its budget. */
  TIMEOUT(false, Category.NOT_STORED),
  /** The load threw. */
  FAILED(false, Category.NOT_STORED);

  /**
   * The exclusive classification of one outcome, one value per documented reason class.
   *
   * <p>The boolean predicates overlap on purpose ({@link #TIMEOUT} is both suppressed and a
   * failure), which is what a caller branching on "can I retry" wants and what a tag cannot use:
   * recording {@code isFailure()} and {@code isSuppressed()} side by side would count a timeout
   * twice. This enum is the partitioning answer, so a caller that tags one value per request — a
   * meter, a log field, a dashboard — reads exactly one.
   */
  public enum Category {
    /** The value was written. */
    APPLIED,
    /** There was nothing to do. */
    NOOP,
    /** The framework refused before touching the source. */
    REFUSED,
    /** The load ran and produced nothing storable. */
    NOT_STORED,
    /** A newer fact won. */
    SUPERSEDED,
    /** No capacity right now; retry may succeed. */
    UNAVAILABLE,
  }

  /** Whether this outcome wrote L1. */
  private final boolean applied;

  /** The exclusive reason class, for metrics and switches that need one value. */
  private final Category category;

  /** One completed stage per constant, so a refused warm path allocates nothing and mutates nothing. */
  private final CompletionStage<WarmOutcome> stage;

  WarmOutcome(boolean applied, Category category) {
    this.applied = applied;
    this.category = category;
    this.stage = CompletableFuture.completedStage(this);
  }

  /**
   * Whether this outcome wrote L1.
   *
   * @return {@code true} for {@link #STORED} only
   */
  public boolean applied() {
    return applied;
  }

  /**
   * The exclusive reason class.
   *
   * @return the category this outcome belongs to
   */
  public Category category() {
    return category;
  }

  /**
   * Whether a live entry is resident after the call — this outcome stored one, or one was already
   * there.
   *
   * <p>The pair a handler asks before arming a renewal: {@link #STORED} and
   * {@link #ALREADY_RESIDENT} are the only outcomes where the key can be renewed. Every other
   * outcome left the table as it was.
   *
   * @return whether a servable entry exists for the key
   */
  public boolean isResident() {
    return this == STORED || this == ALREADY_RESIDENT;
  }

  /**
   * Whether the framework refused before calling the source: the global switch, a missing loader,
   * or a trigger.
   *
   * <p>Equivalent to {@code category() == Category.REFUSED}; a caller that needs "would retrying
   * help" answers no.
   *
   * @return whether policy refused the request
   */
  public boolean isRefusedByPolicy() {
    return category == Category.REFUSED;
  }

  /**
   * Whether the request was suppressed rather than attempted or refused: no capacity, an open
   * breaker, or a timeout.
   *
   * <p><b>Overlaps {@link #isFailure()} on {@link #TIMEOUT}</b>, deliberately: a timeout is both a
   * capacity answer and a failed load. Use {@link #category()} for an exclusive classification.
   *
   * @return whether the request never reached a decision
   */
  public boolean isSuppressed() {
    return this == SATURATED || this == BREAKER_OPEN || this == TIMEOUT;
  }

  /**
   * Whether the load did not deliver a usable value: it threw or ran out of budget.
   *
   * <p><b>Overlaps {@link #isSuppressed()} on {@link #TIMEOUT}</b>; see that method.
   *
   * @return whether the source failed or timed out
   */
  public boolean isFailure() {
    return this == FAILED || this == TIMEOUT;
  }

  /**
   * This outcome as an already-completed stage — the alloc-free answer of every synchronous
   * refusal. The stage is immutable: unlike the {@code CompletableFuture} it wraps, it exposes no
   * way to replace the completion.
   *
   * <p>Internal framework helper: {@link WarmGate}, {@code HotKeyCache} and {@link HotKeyContext}
   * implementations return this cached stage on synchronous outcomes to avoid allocating a future
   * per decision.
   *
   * @return a completed stage holding this constant
   */
  @Internal
  public CompletionStage<WarmOutcome> stage() {
    return stage;
  }
}
