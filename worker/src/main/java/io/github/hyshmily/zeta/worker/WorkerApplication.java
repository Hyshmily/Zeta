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
package io.github.hyshmily.zeta.worker;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;

/**
 * Entry point for the standalone HotKey Worker server.
 *
 * <p>Consumes batched reports from application instances, evaluates the shared sliding window
 * against configured rules, and broadcasts HOT/COOL decisions to connected sessions.
 *
 * <p>Standalone defaults live under {@code META-INF/zeta-worker/} rather than the classpath root so
 * embedding applications keep full control over their own {@code application.yml} and {@code
 * logback-spring.xml}.
 */
@SpringBootApplication
public class WorkerApplication {

  static final String STANDALONE_CONFIG_RESOURCE = "META-INF/zeta-worker/application.yml";
  static final String STANDALONE_LOGGING_CONFIG = "classpath:META-INF/zeta-worker/logback-spring.xml";

  public static void main(String[] args) {
    createApplication().run(args);
  }

  static SpringApplication createApplication() {
    SpringApplication application = new SpringApplication(WorkerApplication.class);
    application.setDefaultProperties(loadStandaloneDefaults());
    return application;
  }

  /**
   * Loads standalone Worker defaults at {@code defaultProperties} precedence so application config,
   * environment variables, and command-line arguments override them.
   */
  static Map<String, Object> loadStandaloneDefaults() {
    ClassPathResource resource = new ClassPathResource(STANDALONE_CONFIG_RESOURCE);
    YamlPropertySourceLoader loader = new YamlPropertySourceLoader();
    Map<String, Object> defaults = new LinkedHashMap<>();
    defaults.put("logging.config", STANDALONE_LOGGING_CONFIG);
    try {
      for (PropertySource<?> source : loader.load("zeta-worker-defaults", resource)) {
        if (source instanceof EnumerablePropertySource<?> enumerable) {
          for (String name : enumerable.getPropertyNames()) {
            Object value = enumerable.getProperty(name);
            if (value != null) {
              defaults.put(name, value);
            }
          }
        }
      }
    } catch (IOException ex) {
      throw new IllegalStateException("Failed to load " + STANDALONE_CONFIG_RESOURCE, ex);
    }
    return defaults;
  }
}
