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
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Monitoring-plane settings bound from the {@code zeta.monitor} prefix, shared by the App-side and
 * Worker-side Actuator endpoints.
 *
 * <p>Endpoint availability itself follows Spring Boot's native switches
 * ({@code management.endpoint.<id>.enabled}); this class carries only the rendering policy.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.monitor")
public class ZetaMonitorProperties {

  /**
   * When {@code true}, Actuator diagnostic endpoints render business keys as per-process HMAC
   * tokens ({@code k#…(len=N)}) instead of plaintext. Tokens are stable within one process and
   * cannot be reversed offline; endpoints still require independent access control.
   */
  private boolean redactKeys = true;
}
