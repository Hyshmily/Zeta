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
package io.github.hyshmily.zeta.worker.detection.rule;

import io.github.hyshmily.zeta.util.Internal;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;

/**
 * Runtime rule reload port invoked by management endpoints without coupling endpoints to
 * configuration classes.
 */
@Internal
public interface RuleReloader {
  /** Reloads rules from {@link #sourcePath()} and atomically publishes valid changes. */
  ReloadResult reload();

  /** Returns the configured rules file path, or {@code null} when no reloadable file is active. */
  @Nullable
  Path sourcePath();

  /**
   * Outcome of one reload attempt.
   *
   * @param reloaded   {@code true} when rules, auth tokens, or client-identity allowlists changed
   * @param rulesHash  active rule-set fingerprint
   * @param rulesCount number of explicit non-default rules
   * @param reloads    cumulative number of published rule-set reloads
   */
  record ReloadResult(boolean reloaded, String rulesHash, int rulesCount, long reloads) {}
}
