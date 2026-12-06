package com.sentinel.arbiter.rbacabac;

import com.sentinel.arbiter.common.model.ClientStatus;
import java.time.Instant;
import java.util.UUID;

public record ApiClientDto(
    UUID id,
    UUID tenantId,
    String clientId,
    String clientName,
    long secretVersion,
    String scopes,
    ClientStatus status,
    Instant revokedAt,
    Instant createdAt,
    Instant updatedAt) {}
