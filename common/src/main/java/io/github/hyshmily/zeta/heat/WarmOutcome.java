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
 * {@code CompletableFuture} — so the gates that answer synchronously (a live resident, a dynamic
 * TTL, a closed global switch, a saturated limiter) hand back one of these instead of building a
 * future per call. A mutable future on a public SPI would let any caller {@code obtrudeValue} the
 * shared constant and poison the answer every other caller receives.
 *
 * <p><b>What a caller may conclude.</b> {@link #applied()} is true for exactly one constant:
 * {@link #STORED} is the only outcome that wrote or refreshed L1. Every other outcome left the
 * table as it was, and each names a different reason so an operator can tell "there was nothing to
 * do" ({@link #ALREADY_RESIDENT}, {@link #ABSENT_OR_EXPIRED}) from "the framework refused"
 * ({@link #DISABLED}, {@link #NO_LOADER}, {@link #TRIGGER_REJECTED}, {@link #DYNAMIC_TTL}) from
 * "the load did not produce a storable value" ({@link #EMPTY}, {@link #DECLINED}, {@link #FAILED},
 * {@link #TIMEOUT}) from "a newer fact won" ({@link #SUPERSEDED}) and "no capacity right now"
 * ({@link #SATURATED}, {@link #BREAKER_OPEN}).
 */
public enum WarmOutcome {
  /** The loaded value was written to L1: the one applied outcome. */
  STORED(true),
  /** A live resident already exists, so nothing was loaded. */
  ALREADY_RESIDENT(false),
  /** No servable resident exists for the renewal, so there was nothing to re-arm. */
  ABSENT_OR_EXPIRED(false),
  /** {@code zeta.local.warm.enabled = false}. */
  DISABLED(false),
  /** The namespace declares no background loader. */
  NO_LOADER(false),
  /** The namespace's heat trigger does not accept the key. */
  TRIGGER_REJECTED(false),
  /** A cold prewarm of a dynamic-TTL namespace has no static lifetime to store under. */
  DYNAMIC_TTL(false),
  /** The background limiter or the executor had no capacity. */
  SATURATED(false),
  /** The key's circuit breaker denied the load, so the source was never called. */
  BREAKER_OPEN(false),
  /** A tombstone, a newer resident or a soft settlement outran this request. */
  SUPERSEDED(false),
  /** The source returned no value. */
  EMPTY(false),
  /** The loader's {@code isCacheable} declined the loaded value. */
  DECLINED(false),
  /** The load exceeded its budget. */
  TIMEOUT(false),
  /** The load threw. */
  FAILED(false);

  /** One completed stage per constant, so a refused warm path allocates nothing and mutates nothing. */
  private final CompletionStage<WarmOutcome> stage;

  /** Whether this outcome wrote L1. */
  private final boolean applied;

  WarmOutcome(boolean applied) {
    this.applied = applied;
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
   * This outcome as an already-completed stage — the alloc-free answer of every synchronous
   * refusal. The stage is immutable: unlike the {@code CompletableFuture} it wraps, it exposes no
   * way to replace the completion.
   *
   * @return a completed stage holding this constant
   */
  @Internal
  public CompletionStage<WarmOutcome> stage() {
    return stage;
  }
}
