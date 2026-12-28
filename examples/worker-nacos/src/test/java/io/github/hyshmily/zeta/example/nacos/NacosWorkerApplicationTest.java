package io.github.hyshmily.zeta.example.nacos;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.config.TenantRuntime;
import io.github.hyshmily.zeta.worker.config.TenantRuntimes;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import io.github.hyshmily.zeta.worker.config.WorkerConfigReloader;
import io.github.hyshmily.zeta.worker.config.WorkerGracefulShutdown;
import io.github.hyshmily.zeta.worker.detection.rule.RuleReloader;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@AutoConfigureObservability
@SpringBootTest(
  webEnvironment = WebEnvironment.RANDOM_PORT,
  properties = {
    "spring.cloud.nacos.discovery.enabled=false",
    "spring.cloud.discovery.enabled=false",
    "spring.config.additional-location=optional:file:./config/",
    "zeta.transport.port=0",
  }
)
class NacosWorkerApplicationTest {

  @TempDir
  static Path tempDir;

  @DynamicPropertySource
  static void isolatedEpochFile(DynamicPropertyRegistry registry) {
    registry.add("zeta.worker.epoch-file", () -> tempDir.resolve("epoch").toString());
  }

  @Autowired
  private TestRestTemplate rest;

  @Autowired
  private Environment environment;

  @Autowired
  private ApplicationContext context;

  @Test
  void workerBeansWireAndHostApplicationConfigWins() {
    TenantRuntimes runtimes = context.getBean(TenantRuntimes.class);
    TenantRuntime sole = runtimes.sole();
    RuleResolver rules = sole.rules();

    assertThat(context.getBean(WorkerAutoConfiguration.class)).isNotNull();
    assertThat(context.getBean(WorkerGracefulShutdown.class)).isNotNull();
    assertThat(context.getBean(GrpcWorkerServer.class)).isNotNull();
    assertThat(runtimes).isNotNull();
    assertThat(rules).isNotNull();

    assertThat(environment.getProperty("spring.application.name")).isEqualTo("zeta-worker");
    assertThat(environment.getProperty("spring.lifecycle.timeout-per-shutdown-phase")).isEqualTo("15s");
    assertThat(environment.getProperty("zeta.worker.shutdown-drain-delay")).isEqualTo("3s");
    assertThat(environment.getProperty("spring.cloud.nacos.discovery.metadata.zeta.grpc.port")).isEqualTo("9090");
    assertThat(environment.getProperty("management.endpoints.web.exposure.include")).isEqualTo("health,prometheus");
    assertThat(environment.getProperty("management.endpoint.health.group.liveness.include[0]")).isEqualTo(
      "livenessState"
    );
    assertThat(environment.getProperty("management.endpoint.health.group.liveness.include[1]")).isEqualTo("ping");
    assertThat(environment.getProperty("management.endpoint.health.group.readiness.include[0]")).isEqualTo(
      "readinessState"
    );
  }

  @Test
  void directoryMountedRulesLoadAndReloadCleanly() {
    TenantRuntime sole = context.getBean(TenantRuntimes.class).sole();
    WorkerConfigReloader reloader = sole.reloader();
    RuleResolver rules = sole.rules();

    assertThat(reloader.sourcePath()).isEqualTo(Path.of("config/application.yml").toAbsolutePath().normalize());
    assertThat(rules.ruleCount()).isEqualTo(4);
    assertThat(rules.hash()).isNotBlank();

    RuleReloader.ReloadResult result = reloader.reload();
    assertThat(result.rulesCount()).isEqualTo(4);
    assertThat(result.rulesHash()).isEqualTo(rules.hash());
  }

  @Test
  void actuatorProbesAndPrometheusRespond() {
    ResponseEntity<String> liveness = rest.getForEntity("/actuator/health/liveness", String.class);
    ResponseEntity<String> readiness = rest.getForEntity("/actuator/health/readiness", String.class);
    ResponseEntity<String> prometheus = rest.getForEntity("/actuator/prometheus", String.class);

    assertThat(liveness.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(readiness.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(prometheus.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(prometheus.getBody()).contains("zeta_worker_");
  }
}
