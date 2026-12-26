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

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.platform.commons.support.AnnotationSupport;

/**
 * Stateless JUnit 5 extension that starts an isolated in-process {@link GrpcCluster} per test
 * method, injects it as a test parameter, and closes it deterministically in {@code afterEach}.
 */
public final class GrpcClusterExtension implements BeforeEachCallback, AfterEachCallback, ParameterResolver {

  private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(
    GrpcClusterExtension.class
  );
  private static final String CLUSTER_KEY = "cluster";

  @Override
  public void beforeEach(ExtensionContext context) {
    GrpcTopology topology = context
      .getTestMethod()
      .flatMap(method -> AnnotationSupport.findAnnotation(method, GrpcTopology.class))
      .or(() -> context.getTestClass().flatMap(type -> AnnotationSupport.findAnnotation(type, GrpcTopology.class)))
      .orElse(null);

    GrpcCluster cluster = topology != null ? GrpcCluster.from(topology).start() : GrpcCluster.builder().start();
    try {
      cluster.awaitConnected();
    } catch (Throwable e) {
      cluster.close();
      throw e;
    }
    store(context).put(CLUSTER_KEY, cluster);
  }

  @Override
  public void afterEach(ExtensionContext context) {
    GrpcCluster cluster = store(context).remove(CLUSTER_KEY, GrpcCluster.class);
    if (cluster != null) {
      cluster.close();
    }
  }

  @Override
  public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    return parameterContext.getParameter().getType() == GrpcCluster.class;
  }

  @Override
  public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    GrpcCluster cluster = store(extensionContext).get(CLUSTER_KEY, GrpcCluster.class);
    if (cluster == null) {
      throw new ParameterResolutionException("No GrpcCluster is active in the current test method context");
    }
    return cluster;
  }

  private static ExtensionContext.Store store(ExtensionContext context) {
    return context.getStore(NAMESPACE);
  }
}
