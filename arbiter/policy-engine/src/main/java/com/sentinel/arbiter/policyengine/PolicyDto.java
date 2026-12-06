package com.sentinel.arbiter.policyengine;

import com.sentinel.arbiter.common.model.EnforcementMode;
import java.time.Instant;
import java.util.UUID;

public record PolicyDto(
    UUID id,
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
    Instant effectiveFrom,
    Instant createdAt,
    Instant updatedAt) {}
