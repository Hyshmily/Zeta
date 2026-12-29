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
package io.github.hyshmily.zeta.transport.grpc.testing;

import java.nio.file.Path;
import java.util.Objects;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * Testcontainers container wrapper for the Zeta Worker image.
 *
 * <p>Exposes the gRPC stream port ({@value #GRPC_PORT}) and management port
 * ({@value #MANAGEMENT_PORT}), waiting until {@value #READINESS_PATH} responds with HTTP 200.
 */
public class ZetaWorkerContainer extends GenericContainer<ZetaWorkerContainer> {

  /** Default Worker container image. */
  public static final String DEFAULT_IMAGE = "ghcr.io/hyshmily/zeta-worker:2.0.0";

  /** Default Worker gRPC stream port inside the container. */
  public static final int GRPC_PORT = 9090;

  /** Default Worker management HTTP port inside the container. */
  public static final int MANAGEMENT_PORT = 8080;

  /** Readiness probe path polled before the container is considered started. */
  public static final String READINESS_PATH = "/actuator/health/readiness";

  /** In-container mount path for rules mounted through {@link #withRulesFile(Path)}. */
  public static final String RULES_MOUNT_PATH = "/etc/zeta/application.yml";

  private static final String DEFAULT_REPOSITORY = "ghcr.io/hyshmily/zeta-worker";

  /** Creates a container running {@value #DEFAULT_IMAGE}. */
  public ZetaWorkerContainer() {
    this(DEFAULT_IMAGE);
  }

  /**
   * Creates a container running the given image name or bare tag on
   * {@value #DEFAULT_REPOSITORY}.
   *
   * @param imageNameOrTag full image reference, or a bare tag such as {@code "2.0.0"}
   */
  public ZetaWorkerContainer(String imageNameOrTag) {
    this(resolveImage(imageNameOrTag));
  }

  /**
   * Creates a container running the given parsed {@link DockerImageName}.
   *
   * @param imageName parsed Worker Docker image reference
   */
  public ZetaWorkerContainer(DockerImageName imageName) {
    super(Objects.requireNonNull(imageName, "imageName must not be null"));
    addExposedPorts(GRPC_PORT, MANAGEMENT_PORT);
    setWaitStrategy(Wait.forHttp(READINESS_PATH).forPort(MANAGEMENT_PORT).forStatusCode(200));
  }

  /** Sets {@code ZETA_APP_NAME} for the Worker container. */
  public ZetaWorkerContainer withAppName(String appName) {
    return withEnv("ZETA_APP_NAME", requireNonBlank(appName, "appName"));
  }

  /** Sets {@code ZETA_GROUP} for the Worker container. */
  public ZetaWorkerContainer withGroup(String group) {
    return withEnv("ZETA_GROUP", requireNonBlank(group, "group"));
  }

  /** Sets {@code ZETA_TRANSPORT_AUTH_TOKENS_0} for the Worker container. */
  public ZetaWorkerContainer withAuthToken(String token) {
    return withEnv("ZETA_TRANSPORT_AUTH_TOKENS_0", requireNonBlank(token, "token"));
  }

  /**
   * Copies {@code rulesFile} to {@value #RULES_MOUNT_PATH} and activates it through
   * {@code SPRING_CONFIG_ADDITIONAL_LOCATION}.
   */
  public ZetaWorkerContainer withRulesFile(Path rulesFile) {
    Objects.requireNonNull(rulesFile, "rulesFile must not be null");
    addEnv("SPRING_CONFIG_ADDITIONAL_LOCATION", "optional:file:" + RULES_MOUNT_PATH);
    return withCopyFileToContainer(MountableFile.forHostPath(rulesFile), RULES_MOUNT_PATH);
  }

  /** Returns the mapped {@code host:port} address of the Worker gRPC stream listener. */
  public String workerEndpoint() {
    return getHost() + ":" + getMappedPort(GRPC_PORT);
  }

  /** Returns the mapped {@code http://host:port} base URL of the Worker management server. */
  public String managementBaseUrl() {
    return "http://" + getHost() + ":" + getMappedPort(MANAGEMENT_PORT);
  }

  private static DockerImageName resolveImage(String imageNameOrTag) {
    String value = requireNonBlank(imageNameOrTag, "imageNameOrTag");
    String full = value.indexOf('/') < 0 && value.indexOf(':') < 0 ? DEFAULT_REPOSITORY + ":" + value : value;
    return DockerImageName.parse(full);
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name + " must not be null");
    String trimmed = value.trim();
    if (trimmed.isEmpty()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return trimmed;
  }
}
