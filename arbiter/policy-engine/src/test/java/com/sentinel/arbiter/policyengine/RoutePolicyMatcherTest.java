package com.sentinel.arbiter.policyengine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RoutePolicyMatcherTest {

  @Test
  void exactRouteBeatsPrefixWildcardAndAnyMethod() {
    UUID tenantId = UUID.randomUUID();
    RouteDto wildcardAny =
        new RouteDto(
            UUID.randomUUID(),
            tenantId,
            "wildcard-any",
            "ANY",
            "/api/v1/*",
            "http://upstream:8085",
            1,
            true,
            0,
            Instant.now(),
            Instant.now());
    RouteDto prefixGet =
        new RouteDto(
            UUID.randomUUID(),
            tenantId,
            "prefix-get",
            "GET",
            "/api/v1/orders/*",
            "http://upstream:8085",
            10,
            true,
            0,
            Instant.now(),
            Instant.now());
    RouteDto exactGet =
        new RouteDto(
            UUID.randomUUID(),
            tenantId,
            "exact-get",
            "GET",
            "/api/v1/orders/summary",
            "http://upstream:8085",
            100,
            true,
            0,
            Instant.now(),
            Instant.now());

    var matched =
        RoutePolicyMatcher.matchRoute(
            List.of(wildcardAny, prefixGet, exactGet), "GET", "/api/v1/orders/summary");
    assertTrue(matched.isPresent());
    assertEquals(exactGet.id(), matched.get().id());

    var prefixMatched =
        RoutePolicyMatcher.matchRoute(
            List.of(wildcardAny, prefixGet, exactGet), "GET", "/api/v1/orders/42");
    assertTrue(prefixMatched.isPresent());
    assertEquals(prefixGet.id(), prefixMatched.get().id());
  }
}
