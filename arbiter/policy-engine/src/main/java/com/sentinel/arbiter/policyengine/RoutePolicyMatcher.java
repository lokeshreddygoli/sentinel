package com.sentinel.arbiter.policyengine;

import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

/**
 * Deterministic route and policy matching shared by Arbiter validation and mirrored in Tollgate's
 * local policy cache.
 *
 * <p>Precedence: exact path > longest static prefix > wildcard match; exact HTTP method > ANY;
 * lowest priority value breaks ties. Route-specific policy overrides tenant-default policy.
 */
public final class RoutePolicyMatcher {

  private RoutePolicyMatcher() {}

  public static Optional<RouteDto> matchRoute(
      List<RouteDto> routes, String method, String requestPath) {
    String normMethod = method == null ? "GET" : method.trim().toUpperCase(Locale.ROOT);
    String normPath = (requestPath == null || requestPath.isEmpty()) ? "/" : requestPath;

    return routes.stream()
        .filter(RouteDto::enabled)
        .filter(r -> "ANY".equalsIgnoreCase(r.method()) || normMethod.equalsIgnoreCase(r.method()))
        .filter(r -> pathMatches(r.pathPattern(), normPath))
        .min(
            Comparator.comparingInt((RouteDto r) -> specificityScore(r.pathPattern()))
                .reversed()
                .thenComparingInt(r -> "ANY".equalsIgnoreCase(r.method()) ? 1 : 0)
                .thenComparingInt(RouteDto::priority)
                .thenComparing(r -> r.id().toString()));
  }

  public static Optional<PolicyDto> resolvePolicy(
      List<PolicyDto> policies, UUID tenantId, UUID matchedRouteId) {
    List<PolicyDto> routeSpecific =
        matchedRouteId == null
            ? List.of()
            : policies.stream()
                .filter(p -> p.enabled() && !p.deleted() && p.tenantId().equals(tenantId))
                .filter(p -> matchedRouteId.equals(p.routeId()))
                .sorted(
                    Comparator.comparingInt(PolicyDto::priority)
                        .thenComparing(p -> p.id().toString()))
                .toList();
    if (!routeSpecific.isEmpty()) {
      return Optional.of(routeSpecific.getFirst());
    }
    return policies.stream()
        .filter(
            p ->
                p.enabled() && !p.deleted() && p.tenantId().equals(tenantId) && p.routeId() == null)
        .min(Comparator.comparingInt(PolicyDto::priority).thenComparing(p -> p.id().toString()));
  }

  static boolean pathMatches(String pattern, String requestPath) {
    if (pattern.equals(requestPath)) {
      return true;
    }
    if (pattern.endsWith("/**") || pattern.endsWith("/*")) {
      String prefix =
          pattern.endsWith("/**")
              ? pattern.substring(0, pattern.length() - 3)
              : pattern.substring(0, pattern.length() - 2);
      if (prefix.isEmpty()) {
        return true;
      }
      return requestPath.equals(prefix) || requestPath.startsWith(prefix + "/");
    }
    return false;
  }

  private static int specificityScore(String pattern) {
    if (!pattern.contains("*")) {
      return 10_000 + pattern.length();
    }
    return pattern.replace("*", "").length();
  }
}
