package com.sentinel.arbiter.common.port;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Read-only aggregate query port implemented by lease-manager/application and consumed by
 * forecast-service.
 */
public interface UsageAggregateQueryPort {

  List<UsageBucket> findRecentBuckets(
      UUID tenantId, UUID policyId, int bucketSeconds, Instant since, Instant until);

  record UsageBucket(
      Instant bucketStart,
      int bucketSeconds,
      long allowedCount,
      long deniedCount,
      long totalCost) {}
}
