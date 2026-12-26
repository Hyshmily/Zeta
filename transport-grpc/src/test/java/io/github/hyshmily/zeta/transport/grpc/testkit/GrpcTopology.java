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
package io.github.hyshmily.zeta.transport.grpc.testkit;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Declares an isolated in-process {@link GrpcCluster} topology for a test class or method and
 * registers {@link GrpcClusterExtension} to manage its lifecycle.
 */
@Target({ ElementType.TYPE, ElementType.METHOD })
@Retention(RetentionPolicy.RUNTIME)
@ExtendWith(GrpcClusterExtension.class)
public @interface GrpcTopology {
  /** Number of Worker endpoints in the cluster. */
  int workers() default 1;

  /** Number of App instances connected to every Worker. */
  int apps() default 1;

  /** Tenant name enforced by every Worker's handshake gate. */
  String tenant() default "order";

  /** Number of Worker targets each App's {@code GrpcSyncSink} offers a sync frame to. */
  int syncTargets() default 1;
}
