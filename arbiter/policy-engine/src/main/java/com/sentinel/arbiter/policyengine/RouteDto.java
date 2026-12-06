package com.sentinel.arbiter.policyengine;

import java.time.Instant;
import java.util.UUID;

public record RouteDto(
    UUID id,
    UUID tenantId,
    String name,
    String method,
    String pathPattern,
    String upstreamUrl,
    int priority,
    boolean enabled,
    long version,
    Instant createdAt,
    Instant updatedAt) {}
