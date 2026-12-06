package com.sentinel.arbiter.common.port;

import java.time.Instant;
import java.util.UUID;

/**
 * Cross-module port allowing LeaseManager to query statistical demand forecasts for adaptive
 * sizing.
 */
public interface ForecastSizingPort {

  ForecastRecommendation recommendLeaseSize(
      UUID tenantId,
      UUID policyId,
      long requestedAmount,
      long availablePool,
      long quotaLimit,
      int activeGatewayCount,
      Instant now);

  record ForecastRecommendation(
      long recommendedAmount,
      double predictedRequestsPerMinute,
      double confidence,
      String method) {}
}
