package io.github.hyshmily.zeta.example.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.example.cluster.ClusterDemoApplication.Item;
import io.github.hyshmily.zeta.example.cluster.ClusterDemoApplication.ItemService;
import io.github.hyshmily.zeta.example.cluster.ClusterDemoApplication.PeekResponse;
import io.github.hyshmily.zeta.heat.HeatListener;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.sync.SyncListener;
import io.github.hyshmily.zeta.transport.TransportProperties;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ApplicationContext;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "zeta.cluster.enabled=false")
class ClusterDemoApplicationTest {

  @Autowired
  private Zeta zeta;

  @Autowired
  private ItemService items;

  @Autowired
  private TestRestTemplate rest;

  @Autowired
  private Environment environment;

  @Autowired
  private ApplicationContext context;

  @Test
  void repeatedReadHitsL1AndInheritsPatternTtl() {
    long before = items.originLoads();

    ResponseEntity<Item> first = rest.getForEntity("/items/read-1", Item.class);
    ResponseEntity<Item> second = rest.getForEntity("/items/read-1", Item.class);

    assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(first.getBody()).isEqualTo(new Item("read-1", "Item read-1"));
    assertThat(second.getBody()).isEqualTo(first.getBody());
    assertThat(items.originLoads()).isEqualTo(before + 1);

    EntryView entry = zeta.peekEntry("items:read-1");
    assertThat(EntryView.isLive(entry)).isTrue();
    assertThat(entry.hasSoftTtl()).isTrue();
    assertThat(entry.remainingHard()).isBetween(Duration.ofSeconds(40), Duration.ofMinutes(1));
    assertThat(entry.remainingSoft()).isBetween(Duration.ofSeconds(3), Duration.ofSeconds(10));
  }

  @Test
  void putUpdatesCacheAndInvalidateForcesReload() {
    ResponseEntity<Item> initial = rest.getForEntity("/items/mut-1", Item.class);
    assertThat(initial.getBody()).isEqualTo(new Item("mut-1", "Item mut-1"));
    long afterInitialLoad = items.originLoads();

    ResponseEntity<Item> updated = rest.exchange(
      "/items/mut-1",
      HttpMethod.PUT,
      new HttpEntity<>(Map.of("name", "Updated mut-1")),
      Item.class
    );
    assertThat(updated.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(updated.getBody()).isEqualTo(new Item("mut-1", "Updated mut-1"));
    assertThat(rest.getForObject("/items/mut-1", Item.class)).isEqualTo(new Item("mut-1", "Updated mut-1"));
    assertThat(items.originLoads()).isEqualTo(afterInitialLoad);

    PeekResponse peekResident = rest.getForObject("/items/mut-1/peek", PeekResponse.class);
    assertThat(peekResident).isNotNull();
    assertThat(peekResident.resident()).isTrue();
    assertThat(peekResident.value()).isEqualTo(new Item("mut-1", "Updated mut-1"));

    rest.delete("/items/mut-1");
    PeekResponse peekEvicted = rest.getForObject("/items/mut-1/peek", PeekResponse.class);
    assertThat(peekEvicted).isNotNull();
    assertThat(peekEvicted.resident()).isFalse();

    Item reloaded = rest.getForObject("/items/mut-1", Item.class);
    assertThat(reloaded).isEqualTo(new Item("mut-1", "Item mut-1"));
    assertThat(items.originLoads()).isEqualTo(afterInitialLoad + 1);
  }

  @Test
  void batchReadCoalescesMissesAndHandlesEdgeCaseIds() {
    ParameterizedTypeReference<List<Item>> listType = new ParameterizedTypeReference<>() {};
    long before = items.originLoads();

    ResponseEntity<List<Item>> first = rest.exchange("/items?ids=a,b", HttpMethod.GET, null, listType);
    assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(first.getBody()).containsExactly(new Item("a", "Item a"), new Item("b", "Item b"));
    assertThat(items.originLoads()).isEqualTo(before + 1);

    ResponseEntity<List<Item>> repeat = rest.exchange("/items?ids=a,b", HttpMethod.GET, null, listType);
    assertThat(repeat.getBody()).isEqualTo(first.getBody());
    assertThat(rest.getForObject("/items/b", Item.class)).isEqualTo(new Item("b", "Item b"));
    assertThat(items.originLoads()).isEqualTo(before + 1);

    // Empty and blank/duplicate query parameters normalize cleanly without extra loads.
    ResponseEntity<List<Item>> empty = rest.exchange("/items?ids=", HttpMethod.GET, null, listType);
    assertThat(empty.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(empty.getBody()).isEmpty();

    ResponseEntity<List<Item>> deduped = rest.exchange("/items?ids= ,a,a,", HttpMethod.GET, null, listType);
    assertThat(deduped.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(deduped.getBody()).containsExactly(new Item("a", "Item a"));
    assertThat(items.originLoads()).isEqualTo(before + 1);
  }

  @Test
  void policyListenersAndTransportAuthBindCleanly() {
    KeyPolicyView view = zeta.warm().resolve("items:hot-1");
    assertThat(view.matchedPattern()).isEqualTo("items:*");
    assertThat(view.hasLoader()).isTrue();
    assertThat(view.prewarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(view.keepWarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(view.ttl()).isEqualTo(Ttl.of(Duration.ofMinutes(1), Duration.ofSeconds(10)));

    assertThat(context.getBean(HeatListener.class)).isNotNull();
    assertThat(context.getBean(SyncListener.class)).isNotNull();
    assertThat(context.getBean(ZetaErrorListener.class)).isNotNull();

    assertThat(environment.getProperty("spring.lifecycle.timeout-per-shutdown-phase")).isEqualTo("15s");
    assertThat(environment.getProperty("management.endpoint.health.probes.enabled")).isEqualTo("true");

    TransportProperties transport = Binder.get(environment).bind("zeta.transport", TransportProperties.class).get();
    assertThat(transport.isAuthTokensValid()).isTrue();
    assertThat(transport.primaryAuthToken()).isEqualTo("demo-dev-token");
    assertThat(
      TransportProperties.requireNormalizedAuthTokens("zeta.transport.auth-tokens", transport.getAuthTokens())
    ).containsExactly("demo-dev-token");
  }

  @Test
  void actuatorZetaAndHealthProbesRespond() {
    ParameterizedTypeReference<Map<String, Object>> mapType = new ParameterizedTypeReference<>() {};
    ResponseEntity<Map<String, Object>> actuator = rest.exchange("/actuator/zeta", HttpMethod.GET, null, mapType);
    ResponseEntity<Map<String, Object>> liveness = rest.exchange(
      "/actuator/health/liveness",
      HttpMethod.GET,
      null,
      mapType
    );
    ResponseEntity<Map<String, Object>> readiness = rest.exchange(
      "/actuator/health/readiness",
      HttpMethod.GET,
      null,
      mapType
    );

    assertThat(actuator.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(actuator.getBody()).containsKeys("appName", "instanceId", "nodeId", "local", "report", "cluster");
    assertThat(actuator.getBody().get("appName")).isEqualTo("demo-cluster");
    assertThat(liveness.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(readiness.getStatusCode()).isEqualTo(HttpStatus.OK);
  }
}
