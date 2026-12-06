package com.sentinel.arbiter.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = "com.sentinel.arbiter")
@EntityScan(basePackages = "com.sentinel.arbiter")
@EnableJpaRepositories(basePackages = "com.sentinel.arbiter")
@EnableScheduling
public class ArbiterApplication {

  public static void main(String[] args) {
    SpringApplication.run(ArbiterApplication.class, args);
  }
}
