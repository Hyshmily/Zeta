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
package io.github.hyshmily.zeta.autoconfigure;

import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Deployment-identity and cluster-endpoint properties bound to the {@code zeta} prefix.
 *
 * <p>The application name identifies the tenant during transport handshake. {@link #workers}
 * supplies Worker endpoints as static host entries ({@code "worker-1:9090"}, {@code "[::1]:9090"}),
 * a {@code dns://...} URI ({@code "dns://zeta-worker"}), or a {@code discovery://...} URI.
 */
@Internal
@Data
@Validated
@ConfigurationProperties(prefix = "zeta")
public class ZetaAppProperties {

  /** Shared default application name. */
  public static final String DEFAULT_APP_NAME = "default";

  /** Shared default Worker pool group name. */
  public static final String DEFAULT_GROUP = "default";

  /** Application name used for tenant isolation of every cluster plane. */
  @NotBlank
  @Pattern(regexp = "^[A-Za-z0-9_-]+$", message = "appName must match ^[A-Za-z0-9_-]+$")
  private String appName = DEFAULT_APP_NAME;

  /** Worker pool group name matched during transport handshake and discovery filtering. */
  @NotBlank
  @Pattern(regexp = "^[A-Za-z0-9_-]+$", message = "group must match ^[A-Za-z0-9_-]+$")
  private String group = DEFAULT_GROUP;

  /** Static Worker endpoints or a single {@code dns://...} / {@code discovery://...} URI. */
  @NotNull
  private List<String> workers = new ArrayList<>();

  /**
   * Whether the application still uses the shared default name.
   *
   * @return {@code true} when {@code app-name} equals {@link #DEFAULT_APP_NAME}
   */
  public boolean isDefaultAppName() {
    return DEFAULT_APP_NAME.equals(appName);
  }

  /**
   * Whether the deployment uses the shared default Worker pool group.
   *
   * @return {@code true} when {@code group} equals {@link #DEFAULT_GROUP}
   */
  public boolean isDefaultGroup() {
    return DEFAULT_GROUP.equals(group);
  }
}
