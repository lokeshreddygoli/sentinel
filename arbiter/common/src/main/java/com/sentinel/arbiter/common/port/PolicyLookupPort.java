package com.sentinel.arbiter.common.port;

import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.TenantStatus;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/** Read-only cross-module view of policy & tenant state for LeaseManager. */
public interface PolicyLookupPort {

  Optional<PolicyView> findPolicy(UUID policyId);

  Optional<TenantStatus> findTenantStatus(UUID tenantId);

  record PolicyView(
      UUID policyId,
      UUID tenantId,
      UUID routeId,
      String name,
      double requestsPerSecond,
      long burstCapacity,
      long quotaLimit,
      long quotaWindowSeconds,
      EnforcementMode enforcementMode,
      long requestCost,
      int priority,
      boolean enabled,
      boolean deleted,
      long version,
      Instant effectiveFrom) {}
}
