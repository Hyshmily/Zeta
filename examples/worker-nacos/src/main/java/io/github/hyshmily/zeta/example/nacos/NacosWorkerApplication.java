package io.github.hyshmily.zeta.example.nacos;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Custom Spring Boot Worker entry point registering with Nacos Discovery. */
@SpringBootApplication
public class NacosWorkerApplication {

  public static void main(String[] args) {
    SpringApplication.run(NacosWorkerApplication.class, args);
  }
}
