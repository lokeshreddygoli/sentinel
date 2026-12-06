package com.sentinel.arbiter.app.outbox;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.arbiter.app.outbox.PostgresOutboxPublisher.OutboxCommittedEvent;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.TenantStatus;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.proto.v1.PolicyDelta;
import com.sentinel.proto.v1.PolicySpec;
import com.sentinel.proto.v1.RevocationEntry;
import com.sentinel.proto.v1.RouteDelta;
import com.sentinel.proto.v1.RouteSpec;
import com.sentinel.proto.v1.StreamPoliciesResponse;
import com.sentinel.proto.v1.TenantDelta;
import com.sentinel.proto.v1.TenantSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.TransactionTemplate;

/** Polls pending outbox events transactionally and broadcasts protobuf deltas over gRPC streams. */
@Component
public class OutboxProcessor {

  private static final Logger log = LoggerFactory.getLogger(OutboxProcessor.class);

  private final JdbcTemplate jdbc;
  private final PolicyStreamHub streamHub;
  private final ObjectMapper objectMapper;
  private final TimeProvider clock;
  private final TransactionTemplate txTemplate;
  private final AtomicLong pendingGauge = new AtomicLong(0);

  public OutboxProcessor(
      JdbcTemplate jdbc,
      PolicyStreamHub streamHub,
      ObjectMapper objectMapper,
      TimeProvider clock,
      TransactionTemplate txTemplate,
      MeterRegistry meterRegistry) {
    this.jdbc = jdbc;
    this.streamHub = streamHub;
    this.objectMapper = objectMapper;
    this.clock = clock;
    this.txTemplate = txTemplate;
    meterRegistry.gauge("sentinel.arbiter.outbox.pending", pendingGauge);
  }

  @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
  public void onOutboxCommitted(OutboxCommittedEvent event) {
    processPending();
  }

  @Scheduled(fixedDelayString = "${sentinel.outbox.poll-interval-ms:250}")
  public int processPending() {
    Integer count =
        txTemplate.execute(
            status -> {
              List<OutboxRow> rows =
                  jdbc.query(
                      """
                      SELECT id, event_type, payload_json
                      FROM outbox_events
                      WHERE status = 'PENDING'
                      ORDER BY id ASC
                      LIMIT 100
                      FOR UPDATE SKIP LOCKED
                      """,
                      (rs, i) ->
                          new OutboxRow(
                              rs.getLong("id"),
                              rs.getString("event_type"),
                              rs.getString("payload_json")));

              for (OutboxRow row : rows) {
                try {
                  StreamPoliciesResponse.Builder builder = toStreamResponse(row);
                  if (builder != null) {
                    streamHub.publishDelta(row.id(), builder);
                  }
                  jdbc.update(
                      "UPDATE outbox_events SET status = 'DISPATCHED', dispatched_at = ? WHERE id = ?",
                      Timestamp.from(clock.now()),
                      row.id());
                } catch (Exception ex) {
                  log.error("Failed to dispatch outbox event id={}: {}", row.id(), ex.getMessage());
                  jdbc.update(
                      """
                      UPDATE outbox_events
                      SET retry_count = retry_count + 1,
                          status = CASE WHEN retry_count >= 9 THEN 'FAILED' ELSE 'PENDING' END
                      WHERE id = ?
                      """,
                      row.id());
                }
              }

              Long remaining =
                  jdbc.queryForObject(
                      "SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'", Long.class);
              pendingGauge.set(remaining != null ? remaining : 0L);
              return rows.size();
            });
    return count != null ? count : 0;
  }

  private StreamPoliciesResponse.Builder toStreamResponse(OutboxRow row) throws Exception {
    JsonNode root = objectMapper.readTree(row.payloadJson());
    StreamPoliciesResponse.Builder builder = StreamPoliciesResponse.newBuilder();
    switch (row.eventType()) {
      case "TENANT_UPSERTED" -> {
        JsonNode t = root.path("tenant");
        builder.setTenantDelta(
            TenantDelta.newBuilder()
                .setDeleted(false)
                .setTenant(
                    TenantSummary.newBuilder()
                        .setTenantId(t.path("id").asText())
                        .setName(t.path("name").asText())
                        .setStatus(TenantStatus.valueOf(t.path("status").asText()).toProto())
                        .setVersion(t.path("version").asLong())
                        .setUpdatedAt(parseInstantProto(t.path("updatedAt").asText()))
                        .build())
                .build());
      }
      case "ROUTE_UPSERTED", "ROUTE_DELETED" -> {
        JsonNode r = root.path("route");
        boolean deleted = root.path("deleted").asBoolean(false);
        builder.setRouteDelta(
            RouteDelta.newBuilder()
                .setDeleted(deleted)
                .setRoute(
                    RouteSpec.newBuilder()
                        .setRouteId(r.path("id").asText())
                        .setTenantId(r.path("tenantId").asText())
                        .setName(r.path("name").asText())
                        .setMethod(r.path("method").asText())
                        .setPathPattern(r.path("pathPattern").asText())
                        .setUpstreamUrl(r.path("upstreamUrl").asText())
                        .setPriority(r.path("priority").asInt())
                        .setEnabled(r.path("enabled").asBoolean())
                        .setVersion(r.path("version").asLong())
                        .setUpdatedAt(parseInstantProto(r.path("updatedAt").asText()))
                        .build())
                .build());
      }
      case "POLICY_UPSERTED", "POLICY_DELETED" -> {
        JsonNode p = root.path("policy");
        boolean deleted = root.path("deleted").asBoolean(false);
        builder.setPolicyDelta(
            PolicyDelta.newBuilder()
                .setDeleted(deleted)
                .setPolicy(
                    PolicySpec.newBuilder()
                        .setPolicyId(p.path("id").asText())
                        .setTenantId(p.path("tenantId").asText())
                        .setRouteId(p.path("routeId").isNull() ? "" : p.path("routeId").asText(""))
                        .setName(p.path("name").asText())
                        .setRequestsPerSecond(p.path("requestsPerSecond").asDouble())
                        .setBurstCapacity(p.path("burstCapacity").asLong())
                        .setQuotaLimit(p.path("quotaLimit").asLong())
                        .setQuotaWindowSeconds(p.path("quotaWindowSeconds").asLong())
                        .setEnforcementMode(
                            EnforcementMode.valueOf(p.path("enforcementMode").asText()).toProto())
                        .setRequestCost(p.path("requestCost").asLong(1))
                        .setPriority(p.path("priority").asInt())
                        .setEnabled(p.path("enabled").asBoolean())
                        .setVersion(p.path("version").asLong())
                        .setEffectiveFrom(parseInstantProto(p.path("effectiveFrom").asText()))
                        .setUpdatedAt(parseInstantProto(p.path("updatedAt").asText()))
                        .build())
                .build());
      }
      case "TOKEN_REVOKED" ->
          builder.setRevocation(
              RevocationEntry.newBuilder()
                  .setRevocationId(root.path("revocationId").asText())
                  .setTenantId(root.path("tenantId").asText(""))
                  .setClientId(root.path("clientId").asText(""))
                  .setTokenJti(root.path("tokenJti").asText(""))
                  .setReason(root.path("reason").asText(""))
                  .setRevokedAt(parseInstantProto(root.path("revokedAt").asText()))
                  .setExpiresAt(parseInstantProto(root.path("expiresAt").asText()))
                  .build());
      default -> {
        return null;
      }
    }
    return builder;
  }

  private static com.google.protobuf.Timestamp parseInstantProto(String iso) {
    if (iso == null || iso.isBlank() || "null".equals(iso)) {
      return TimeProvider.toProto(Instant.now());
    }
    try {
      return TimeProvider.toProto(Instant.parse(iso));
    } catch (Exception ex) {
      return TimeProvider.toProto(Instant.now());
    }
  }

  private record OutboxRow(long id, String eventType, String payloadJson) {}
}
