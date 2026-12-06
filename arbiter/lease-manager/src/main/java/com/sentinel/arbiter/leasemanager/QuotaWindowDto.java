package com.sentinel.arbiter.leasemanager;

import com.sentinel.arbiter.common.model.EnforcementMode;
import java.time.Instant;
import java.util.UUID;

public record QuotaWindowDto(
    UUID id,
    UUID tenantId,
    UUID policyId,
    Instant windowStart,
    Instant windowEnd,
    long quotaLimit,
    long authorizedBudget,
    EnforcementMode enforcementMode,
    long availablePool,
    long activeLeased,
    long settledConsumed,
    long uncertainExpired) {}
