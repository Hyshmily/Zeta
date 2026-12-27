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
package io.github.hyshmily.zeta.util.executor;

import io.github.hyshmily.zeta.util.Internal;
import java.util.List;
import java.util.concurrent.Executor;

/**
 * Common lifecycle and admission contract shared by Zeta's bounded platform-thread and
 * virtual-thread executors.
 */
@Internal
public interface ZetaExecutor extends Executor {
  /** Stops accepting new tasks while allowing already-accepted tasks to finish. */
  void shutdown();

  /** Stops accepting new tasks, drains queued tasks, and interrupts active tasks. */
  List<Runnable> shutdownNow();

  /** Stops accepting tasks, waits up to the drain budget for completion, then calls {@link #shutdownNow()}. */
  void shutdownGracefully();

  /** Returns the current count of accepted tasks (active plus queued). */
  int getSubmittedTasksCount();

  /** Returns the maximum number of accepted tasks (concurrency ceiling plus queue capacity). */
  int getMaxSubmittedTaskCount();
}
