package com.sentinel.arbiter.common.port;

import java.util.Map;
import java.util.UUID;

/** Cross-module port for recording immutable audit entries within active transactions. */
public interface AuditLogPort {

  void record(AuditEntry entry);

  record AuditEntry(
      UUID tenantId,
      String actorId,
      String actorType,
      String action,
      String resourceType,
      String resourceId,
      String outcome,
      String traceId,
      String requestId,
      String sourceIp,
      Map<String, Object> details) {}
}
