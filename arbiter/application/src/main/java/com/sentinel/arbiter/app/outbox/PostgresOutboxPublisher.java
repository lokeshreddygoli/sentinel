package com.sentinel.arbiter.app.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.arbiter.common.port.OutboxPublisherPort;
import com.sentinel.arbiter.common.time.TimeProvider;
import java.sql.Timestamp;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/** Writes transactional outbox events inside the active PostgreSQL database transaction. */
@Service
public class PostgresOutboxPublisher implements OutboxPublisherPort {

  public record OutboxCommittedEvent(long outboxId) {}

  private final JdbcTemplate jdbc;
  private final ObjectMapper objectMapper;
  private final TimeProvider clock;
  private final ApplicationEventPublisher eventPublisher;

  public PostgresOutboxPublisher(
      JdbcTemplate jdbc,
      ObjectMapper objectMapper,
      TimeProvider clock,
      ApplicationEventPublisher eventPublisher) {
    this.jdbc = jdbc;
    this.objectMapper = objectMapper;
    this.clock = clock;
    this.eventPublisher = eventPublisher;
  }

  @Override
  public long enqueue(
      String eventType, String aggregateType, String aggregateId, UUID tenantId, Object payload) {
    String json;
    try {
      json = objectMapper.writeValueAsString(payload);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed to serialize outbox payload", ex);
    }
    Long id =
        jdbc.queryForObject(
            """
            INSERT INTO outbox_events (event_type, aggregate_type, aggregate_id, tenant_id, payload_json, status, retry_count, created_at)
            VALUES (?, ?, ?, ?, CAST(? AS jsonb), 'PENDING', 0, ?)
            RETURNING id
            """,
            Long.class,
            eventType,
            aggregateType,
            aggregateId,
            tenantId,
            json,
            Timestamp.from(clock.now()));
    long outboxId = id != null ? id : 0L;
    eventPublisher.publishEvent(new OutboxCommittedEvent(outboxId));
    return outboxId;
  }
}
