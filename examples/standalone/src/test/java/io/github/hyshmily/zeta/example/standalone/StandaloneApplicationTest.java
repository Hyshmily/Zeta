package io.github.hyshmily.zeta.example.standalone;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.policy.Ttl;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ApplicationContext;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

// @SpringBootTest bypasses main(), so pass the Actuator exposure property here explicitly.
@SpringBootTest(
  webEnvironment = WebEnvironment.RANDOM_PORT,
  properties = "management.endpoints.web.exposure.include=health,zeta"
)
class StandaloneApplicationTest {

  @Autowired
  private Zeta zeta;

  @Autowired
  private TestRestTemplate rest;

  @Autowired
  private ProductService products;

  @Autowired
  private ApplicationContext context;

  @Test
  void repeatedReadHitsL1CacheAndInheritsPatternTtl() {
    long before = products.originLoads();

    ResponseEntity<Product> first = rest.getForEntity("/products/read-1", Product.class);
    ResponseEntity<Product> second = rest.getForEntity("/products/read-1", Product.class);

    assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(first.getBody()).isEqualTo(new Product("read-1", "Product read-1"));
    assertThat(second.getBody()).isEqualTo(first.getBody());
    assertThat(products.originLoads()).isEqualTo(before + 1);

    EntryView entry = zeta.peekEntry("products:read-1");
    assertThat(EntryView.isLive(entry)).isTrue();
    assertThat(entry.hasSoftTtl()).isTrue();
    assertThat(entry.remainingHard()).isBetween(Duration.ofSeconds(40), Duration.ofMinutes(1));
    assertThat(entry.remainingSoft()).isBetween(Duration.ofSeconds(5), Duration.ofSeconds(15));
  }

  @Test
  void blankIdConditionBypassesCache() {
    long before = products.originLoads();

    Product blank = products.findById("   ");

    assertThat(blank).isEqualTo(new Product("   ", "Product    "));
    assertThat(products.originLoads()).isEqualTo(before + 1);
  }

  @Test
  void putUpdatesCacheEvictsOnBlankNameAndInvalidateForcesReload() {
    ResponseEntity<Product> initial = rest.getForEntity("/products/mut-1", Product.class);
    assertThat(initial.getBody()).isEqualTo(new Product("mut-1", "Product mut-1"));
    long afterInitialLoad = products.originLoads();

    ResponseEntity<Product> updated = rest.exchange(
      "/products/mut-1",
      HttpMethod.PUT,
      new HttpEntity<>(Map.of("name", "Updated mut-1")),
      Product.class
    );
    assertThat(updated.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(updated.getBody()).isEqualTo(new Product("mut-1", "Updated mut-1"));
    assertThat(rest.getForObject("/products/mut-1", Product.class)).isEqualTo(new Product("mut-1", "Updated mut-1"));
    assertThat(products.originLoads()).isEqualTo(afterInitialLoad);

    // Updating a cached product with a blank name vetoes @ZetaPut and fires co-declared @ZetaInvalidate.
    ResponseEntity<Product> blanked = rest.exchange(
      "/products/mut-1",
      HttpMethod.PUT,
      new HttpEntity<>(Map.of("name", "   ")),
      Product.class
    );
    assertThat(blanked.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(blanked.getBody()).isEqualTo(new Product("mut-1", "   "));
    assertThat(zeta.peek("products:mut-1", Product.class)).isNull();
    assertThat(rest.getForObject("/products/mut-1", Product.class)).isEqualTo(new Product("mut-1", "   "));
    assertThat(products.originLoads()).isEqualTo(afterInitialLoad + 1);

    rest.delete("/products/mut-1");
    Product reloaded = rest.getForObject("/products/mut-1", Product.class);
    assertThat(reloaded).isEqualTo(new Product("mut-1", "Product mut-1"));
    assertThat(products.originLoads()).isEqualTo(afterInitialLoad + 2);
  }

  @Test
  void batchReadCoalescesMissesAndHandlesEdgeCaseIds() {
    ParameterizedTypeReference<List<Product>> listType = new ParameterizedTypeReference<>() {};
    long before = products.originLoads();

    ResponseEntity<List<Product>> first = rest.exchange("/products?ids=b1,b2,b3", HttpMethod.GET, null, listType);
    assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(first.getBody()).containsExactly(
      new Product("b1", "Product b1"),
      new Product("b2", "Product b2"),
      new Product("b3", "Product b3")
    );
    assertThat(products.originLoads()).isEqualTo(before + 1);

    // Repeat batch and single-key reads hit entries populated by getAll.
    ResponseEntity<List<Product>> repeat = rest.exchange("/products?ids=b1,b2,b3", HttpMethod.GET, null, listType);
    assertThat(repeat.getBody()).isEqualTo(first.getBody());
    assertThat(rest.getForObject("/products/b2", Product.class)).isEqualTo(new Product("b2", "Product b2"));
    assertThat(products.originLoads()).isEqualTo(before + 1);

    // Partial hit loads only the missing key in one batch call.
    ResponseEntity<List<Product>> partial = rest.exchange("/products?ids=b2,b4", HttpMethod.GET, null, listType);
    assertThat(partial.getBody()).containsExactly(new Product("b2", "Product b2"), new Product("b4", "Product b4"));
    assertThat(products.originLoads()).isEqualTo(before + 2);

    // Empty and blank/duplicate query parameters normalize cleanly without extra loads.
    ResponseEntity<List<Product>> empty = rest.exchange("/products?ids=", HttpMethod.GET, null, listType);
    assertThat(empty.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(empty.getBody()).isEmpty();

    ResponseEntity<List<Product>> deduped = rest.exchange("/products?ids= ,b2,b2,", HttpMethod.GET, null, listType);
    assertThat(deduped.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(deduped.getBody()).containsExactly(new Product("b2", "Product b2"));
    assertThat(products.originLoads()).isEqualTo(before + 2);
  }

  @Test
  void policyConfigurerAndErrorListenerWireCleanly() {
    KeyPolicyView view = zeta.warm().resolve("products:42");

    assertThat(view.matchedPattern()).isEqualTo("products:*");
    assertThat(view.hasLoader()).isTrue();
    assertThat(view.keepWarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(view.ttl()).isEqualTo(Ttl.of(Duration.ofMinutes(1), Duration.ofSeconds(15)));
    assertThat(context.getBean(ZetaErrorListener.class)).isNotNull();
  }

  @Test
  void actuatorZetaEndpointAndStatsRespond() {
    ParameterizedTypeReference<Map<String, Object>> mapType = new ParameterizedTypeReference<>() {};
    ResponseEntity<Map<String, Object>> actuator = rest.exchange("/actuator/zeta", HttpMethod.GET, null, mapType);
    ResponseEntity<Map<String, Object>> stats = rest.exchange("/stats", HttpMethod.GET, null, mapType);

    assertThat(actuator.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(actuator.getBody()).containsKeys("appName", "instanceId", "nodeId", "local", "report", "cluster");
    @SuppressWarnings("unchecked")
    Map<String, Object> local = (Map<String, Object>) actuator.getBody().get("local");
    assertThat(local).containsKeys("cacheSize", "cacheHits", "cacheMisses", "cacheHitRate", "topKeys");

    assertThat(stats.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(stats.getBody()).containsKeys(
      "originLoads",
      "cacheHits",
      "cacheMisses",
      "cacheHitRate",
      "cacheSize",
      "topKeys"
    );
  }
}
