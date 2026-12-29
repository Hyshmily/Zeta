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
package io.github.hyshmily.zeta.policy;

/**
 * Controls how an App scopes its Worker downlink prefix subscription.
 */
public enum SubscriptionMode {
  /**
   * Derives the initial subscription from declared patterns, annotations, and explicit entries,
   * widening automatically to wildcard when an unbounded key source, custom callback, or uncovered
   * key/prefix is observed.
   */
  AUTO,

  /**
   * Subscribes strictly to the union of declared patterns, annotations, and explicit entries;
   * never widens automatically and logs a one-shot warning when an uncovered key or prefix is seen.
   */
  STRICT,

  /** Always subscribes to every key and prefix ({@code *}). */
  ALL,
}
