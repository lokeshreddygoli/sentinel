package com.sentinel.arbiter.app.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.arbiter.common.port.AuditLogPort;
import com.sentinel.arbiter.common.time.TimeProvider;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** PostgreSQL partitioned audit logger and indexed paginated search service. */
@Service
public class PostgresAuditService implements AuditLogPort {

  private final JdbcTemplate jdbc;
  private final ObjectMapper objectMapper;
  private final TimeProvider clock;

  public PostgresAuditService(JdbcTemplate jdbc, ObjectMapper objectMapper, TimeProvider clock) {
    this.jdbc = jdbc;
    this.objectMapper = objectMapper;
    this.clock = clock;
  }

  public record AuditLogView(
      UUID id,
      UUID tenantId,
      String actorId,
      String actorType,
      String action,
      String resourceType,
      String resourceId,
      String outcome,
      String traceId,
      String requestId,
      String detailsJson,
      Instant createdAt) {}

  @Override
  @Transactional
  public void record(AuditEntry entry) {
    String json;
    try {
      json = objectMapper.writeValueAsString(entry.details() != null ? entry.details() : Map.of());
    } catch (JsonProcessingException ex) {
      json = "{}";
    }
    jdbc.update(
        """
        INSERT INTO audit_logs (
            id, tenant_id, actor_id, actor_type, action, resource_type, resource_id,
            outcome, trace_id, request_id, source_ip, details, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ?)
        """,
        UUID.randomUUID(),
        entry.tenantId(),
        entry.actorId() != null ? entry.actorId() : "system",
        entry.actorType() != null ? entry.actorType() : "SYSTEM",
        entry.action(),
        entry.resourceType(),
        entry.resourceId(),
        entry.outcome(),
        entry.traceId(),
        entry.requestId(),
        entry.sourceIp(),
        json,
        Timestamp.from(clock.now()));
  }

  @Transactional(readOnly = true)
  public List<AuditLogView> search(
      UUID tenantId, String actorId, String action, Instant from, Instant to, int page, int size) {
    int limit = Math.min(Math.max(size, 1), 200);
    int offset = Math.max(page, 0) * limit;
    Instant effectiveFrom = from != null ? from : clock.now().minusSeconds(86400 * 30L);
    Instant effectiveTo = to != null ? to : clock.now().plusSeconds(60);
    String cleanActor = (actorId == null || actorId.isBlank()) ? null : actorId.trim();
    String cleanAction = (action == null || action.isBlank()) ? null : action.trim();

    return jdbc.query(
        """
        SELECT id, tenant_id, actor_id, actor_type, action, resource_type, resource_id,
               outcome, trace_id, request_id, details::text AS details_json, created_at
        FROM audit_logs
        WHERE (?::uuid IS NULL OR tenant_id = ?)
          AND (?::text IS NULL OR actor_id = ?)
          AND (?::text IS NULL OR action = ?)
          AND created_at >= ?
          AND created_at <= ?
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        """,
        (rs, i) -> {
          String tRaw = rs.getString("tenant_id");
          return new AuditLogView(
              UUID.fromString(rs.getString("id")),
              tRaw != null ? UUID.fromString(tRaw) : null,
              rs.getString("actor_id"),
              rs.getString("actor_type"),
              rs.getString("action"),
              rs.getString("resource_type"),
              rs.getString("resource_id"),
              rs.getString("outcome"),
              rs.getString("trace_id"),
              rs.getString("request_id"),
              rs.getString("details_json"),
              rs.getTimestamp("created_at").toInstant());
        },
        tenantId,
        tenantId,
        cleanActor,
        cleanActor,
        cleanAction,
        cleanAction,
        Timestamp.from(effectiveFrom),
        Timestamp.from(effectiveTo),
        limit,
        offset);
  }
}
