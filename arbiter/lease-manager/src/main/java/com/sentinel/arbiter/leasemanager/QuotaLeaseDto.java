package com.sentinel.arbiter.leasemanager;

import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.LeaseStatus;
import java.time.Instant;
import java.util.UUID;

public record QuotaLeaseDto(
    UUID leaseId,
    UUID windowId,
    UUID tenantId,
    UUID routeId,
    UUID policyId,
    long policyVersion,
    String gatewayId,
    long nodeEpoch,
    long fencingToken,
    long allocatedAmount,
    long standbyAllowance,
    long lastReportedConsumed,
    long standbyConsumed,
    long uncertainLoaned,
    EnforcementMode enforcementMode,
    Instant windowStart,
    Instant windowEnd,
    Instant issuedAt,
    Instant expiresAt,
    LeaseStatus status) {}
