package com.sentinel.arbiter.policyengine;

import com.sentinel.arbiter.common.model.TenantStatus;
import java.time.Instant;
import java.util.UUID;

public record TenantDto(
    UUID id,
    String name,
    TenantStatus status,
    long version,
    Instant createdAt,
    Instant updatedAt) {}
