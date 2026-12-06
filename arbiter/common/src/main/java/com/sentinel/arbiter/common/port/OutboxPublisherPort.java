package com.sentinel.arbiter.common.port;

import java.util.UUID;

/** Port for publishing transactional outbox events inside the active database transaction. */
public interface OutboxPublisherPort {
  long enqueue(
      String eventType, String aggregateType, String aggregateId, UUID tenantId, Object payload);
}
