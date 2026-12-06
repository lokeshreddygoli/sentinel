package com.sentinel.arbiter.leasemanager;

import java.time.Instant;

public record GatewayNodeDto(
    String gatewayId,
    long currentEpoch,
    String advertiseAddr,
    String peerRpcAddr,
    String version,
    String status,
    long lastAppliedPolicySeq,
    Instant lastSeenAt) {}
