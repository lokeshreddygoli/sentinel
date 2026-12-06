package com.sentinel.arbiter.policyengine;

import java.time.Instant;
import java.util.UUID;

public record PolicyVersionDto(
    UUID id,
    UUID policyId,
    UUID tenantId,
    UUID routeId,
    long version,
    String snapshotJson,
    String changeType,
    String changedBy,
    Instant effectiveFrom,
    Instant createdAt) {}
