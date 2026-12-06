package com.sentinel.arbiter.leasemanager;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.arbiter.common.exception.ResourceNotFoundException;
import com.sentinel.arbiter.common.port.PolicyLookupPort;
import com.sentinel.arbiter.common.port.UsageAggregateQueryPort;
import com.sentinel.arbiter.common.time.TimeProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent PostgreSQL usage event ingestion, rollup aggregation, and failed-event quarantine /
 * replay service.
 */
@Service
public class UsageIngestionService implements UsageAggregateQueryPort {

  private final JdbcTemplate jdbc;
  private final PolicyLookupPort policyLookup;
  private final TimeProvider clock;
  private final ObjectMapper objectMapper;
  private final Counter acceptedCounter;
  private final Counter deduplicatedCounter;
  private final Counter quarantinedCounter;

  public UsageIngestionService(
      JdbcTemplate jdbc,
      PolicyLookupPort policyLookup,
      TimeProvider clock,
      ObjectMapper objectMapper,
      MeterRegistry meterRegistry) {
    this.jdbc = jdbc;
    this.policyLookup = policyLookup;
    this.clock = clock;
    this.objectMapper = objectMapper;
    this.acceptedCounter = meterRegistry.counter("sentinel.arbiter.usage.events.accepted");
    this.deduplicatedCounter = meterRegistry.counter("sentinel.arbiter.usage.events.deduplicated");
    this.quarantinedCounter = meterRegistry.counter("sentinel.arbiter.usage.events.quarantined");
  }

  public record UsageEventInput(
      String eventId,
      String gatewayId,
      long nodeEpoch,
      long sequenceNo,
      String tenantId,
      String routeId,
      String policyId,
      String leaseId,
      long cost,
      boolean allowed,
      int statusCode,
      boolean critical,
      long latencyMicros,
      Instant occurredAt,
      String traceId,
      String requestId) {}

  public record BatchIngestResult(
      int acceptedCount,
      int deduplicatedCount,
      int quarantinedCount,
      long highestAckedSequence,
      List<String> rejectedEventIds,
      List<String> ackedEventIds,
      List<String> quarantinedEventIds,
      List<String> retryableEventIds) {}

  public record FailedEventDto(
      UUID id,
      String sourceType,
      String gatewayId,
      String eventKey,
      String payloadJson,
      String errorReason,
      int retryCount,
      String status,
      Instant createdAt,
      Instant lastRetriedAt) {}

  public record UsageAnalyticsRow(
      UUID tenantId,
      String routeKey,
      UUID policyId,
      Instant bucketStart,
      int bucketSeconds,
      long allowedCount,
      long deniedCount,
      long totalCost,
      long avgLatencyMicros) {}

  private record ValidatedEvent(
      String eventId,
      String effectiveGateway,
      long effectiveEpoch,
      long sequenceNo,
      UUID tenantUuid,
      UsageEventInput input) {}

  private record AggregateKey(
      UUID tenantId, String routeKey, Instant bucketStart, int bucketSeconds) {}

  private static final class AggregateAccumulator {
    UUID policyId;
    long allowedCount;
    long deniedCount;
    long totalCost;
    long totalLatencyMicros;
  }

  @Transactional
  public BatchIngestResult ingestBatch(
      String gatewayId, long nodeEpoch, List<UsageEventInput> events) {
    int accepted = 0;
    int deduped = 0;
    int quarantined = 0;
    long highestSeq = 0;
    List<String> rejected = new ArrayList<>();
    List<String> ackedIds = new ArrayList<>();
    List<String> quarantinedIds = new ArrayList<>();
    List<String> retryableIds = new ArrayList<>();

    Map<UUID, Boolean> tenantExistsCache = new HashMap<>();
    List<ValidatedEvent> candidates = new ArrayList<>(events.size());
    Set<String> seenBatchKeys = new HashSet<>(events.size());

    for (UsageEventInput ev : events) {
      String effectiveGateway =
          (ev.gatewayId() != null && !ev.gatewayId().isBlank()) ? ev.gatewayId() : gatewayId;
      long effectiveEpoch = ev.nodeEpoch() > 0 ? ev.nodeEpoch() : nodeEpoch;
      String evId =
          (ev.eventId() != null && !ev.eventId().isBlank())
              ? ev.eventId()
              : effectiveGateway + ":" + effectiveEpoch + ":" + ev.sequenceNo();

      if (gatewayId != null
          && !gatewayId.isBlank()
          && ev.gatewayId() != null
          && !ev.gatewayId().isBlank()
          && !gatewayId.equals(ev.gatewayId())) {
        quarantineEvent(
            gatewayId, effectiveEpoch, ev, "Spoofed event gateway_id: " + ev.gatewayId());
        quarantined++;
        quarantinedCounter.increment();
        rejected.add(evId);
        quarantinedIds.add(evId);
        continue;
      }

      String validationError = validateEvent(effectiveGateway, effectiveEpoch, ev);
      if (validationError != null) {
        quarantineEvent(effectiveGateway, effectiveEpoch, ev, validationError);
        quarantined++;
        quarantinedCounter.increment();
        rejected.add(evId);
        quarantinedIds.add(evId);
        if (ev.sequenceNo() > highestSeq) {
          highestSeq = ev.sequenceNo();
        }
        continue;
      }

      UUID tenantUuid = UUID.fromString(ev.tenantId());
      boolean tenantKnown =
          tenantExistsCache.computeIfAbsent(
              tenantUuid, tid -> policyLookup.findTenantStatus(tid).isPresent());
      if (!tenantKnown) {
        quarantineEvent(effectiveGateway, effectiveEpoch, ev, "Unknown tenant_id: " + tenantUuid);
        quarantined++;
        quarantinedCounter.increment();
        rejected.add(evId);
        quarantinedIds.add(evId);
        if (ev.sequenceNo() > highestSeq) {
          highestSeq = ev.sequenceNo();
        }
        continue;
      }

      String dedupKey = effectiveGateway + "\0" + effectiveEpoch + "\0" + ev.sequenceNo();
      if (!seenBatchKeys.add(dedupKey)) {
        deduped++;
        deduplicatedCounter.increment();
        ackedIds.add(evId);
      } else {
        candidates.add(
            new ValidatedEvent(
                evId, effectiveGateway, effectiveEpoch, ev.sequenceNo(), tenantUuid, ev));
      }

      if (ev.sequenceNo() > highestSeq) {
        highestSeq = ev.sequenceNo();
      }
    }

    if (!candidates.isEmpty()) {
      Set<String> newlyInsertedKeys = insertDedupKeysBatch(candidates);
      List<ValidatedEvent> acceptedEvents = new ArrayList<>(newlyInsertedKeys.size());
      for (ValidatedEvent cand : candidates) {
        String dedupKey =
            cand.effectiveGateway() + "\0" + cand.effectiveEpoch() + "\0" + cand.sequenceNo();
        if (newlyInsertedKeys.contains(dedupKey)) {
          acceptedEvents.add(cand);
          accepted++;
        } else {
          deduped++;
        }
        ackedIds.add(cand.eventId());
      }
      if (deduped > 0) {
        deduplicatedCounter.increment(deduped);
      }
      if (!acceptedEvents.isEmpty()) {
        persistUsageAndAggregatesBatch(acceptedEvents);
        acceptedCounter.increment(acceptedEvents.size());
      }
    } else if (deduped > 0) {
      deduplicatedCounter.increment(deduped);
    }

    return new BatchIngestResult(
        accepted,
        deduped,
        quarantined,
        highestSeq,
        rejected,
        ackedIds,
        quarantinedIds,
        retryableIds);
  }

  private Set<String> insertDedupKeysBatch(List<ValidatedEvent> candidates) {
    String[] gateways = new String[candidates.size()];
    Long[] epochs = new Long[candidates.size()];
    Long[] sequences = new Long[candidates.size()];
    Timestamp[] timestamps = new Timestamp[candidates.size()];
    for (int i = 0; i < candidates.size(); i++) {
      ValidatedEvent c = candidates.get(i);
      gateways[i] = c.effectiveGateway();
      epochs[i] = c.effectiveEpoch();
      sequences[i] = c.sequenceNo();
      timestamps[i] = Timestamp.from(c.input().occurredAt());
    }

    Set<String> inserted = new HashSet<>(candidates.size());
    jdbc.query(
        con -> {
          PreparedStatement ps =
              con.prepareStatement(
                  """
                  INSERT INTO usage_dedup_keys (gateway_id, node_epoch, sequence_no, occurred_at)
                  SELECT t.gateway_id, t.node_epoch, t.sequence_no, t.occurred_at
                  FROM unnest(?::text[], ?::bigint[], ?::bigint[], ?::timestamptz[])
                    AS t(gateway_id, node_epoch, sequence_no, occurred_at)
                  ON CONFLICT (gateway_id, node_epoch, sequence_no) DO NOTHING
                  RETURNING gateway_id, node_epoch, sequence_no
                  """);
          ps.setArray(1, con.createArrayOf("text", gateways));
          ps.setArray(2, con.createArrayOf("bigint", epochs));
          ps.setArray(3, con.createArrayOf("bigint", sequences));
          ps.setArray(4, con.createArrayOf("timestamptz", timestamps));
          return ps;
        },
        rs -> {
          inserted.add(
              rs.getString("gateway_id")
                  + "\0"
                  + rs.getLong("node_epoch")
                  + "\0"
                  + rs.getLong("sequence_no"));
        });
    return inserted;
  }

  private void persistUsageAndAggregatesBatch(List<ValidatedEvent> acceptedEvents) {
    jdbc.batchUpdate(
        """
        INSERT INTO usage_events (
            id, event_id, gateway_id, node_epoch, sequence_no, tenant_id, route_id, policy_id,
            lease_id, cost, allowed, status_code, critical, latency_micros, trace_id, request_id, occurred_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        acceptedEvents,
        500,
        (ps, cand) -> {
          UsageEventInput ev = cand.input();
          ps.setObject(1, UUID.randomUUID());
          ps.setString(2, cand.eventId());
          ps.setString(3, cand.effectiveGateway());
          ps.setLong(4, cand.effectiveEpoch());
          ps.setLong(5, cand.sequenceNo());
          ps.setObject(6, cand.tenantUuid());
          ps.setObject(7, parseOptionalUuid(ev.routeId()));
          ps.setObject(8, parseOptionalUuid(ev.policyId()));
          ps.setObject(9, parseOptionalUuid(ev.leaseId()));
          ps.setLong(10, ev.cost());
          ps.setBoolean(11, ev.allowed());
          ps.setInt(12, ev.statusCode());
          ps.setBoolean(13, ev.critical());
          ps.setLong(14, Math.max(0L, ev.latencyMicros()));
          ps.setString(15, ev.traceId());
          ps.setString(16, ev.requestId());
          ps.setTimestamp(17, Timestamp.from(ev.occurredAt()));
        });

    Map<AggregateKey, AggregateAccumulator> rollup = new LinkedHashMap<>();
    for (ValidatedEvent cand : acceptedEvents) {
      UsageEventInput ev = cand.input();
      UUID routeUuid = parseOptionalUuid(ev.routeId());
      UUID policyUuid = parseOptionalUuid(ev.policyId());
      String routeKey = routeUuid != null ? routeUuid.toString() : "__tenant__";
      long allowedDelta = ev.allowed() ? 1L : 0L;
      long deniedDelta = ev.allowed() ? 0L : 1L;
      long costDelta = ev.allowed() ? ev.cost() : 0L;
      long latencyDelta = Math.max(0L, ev.latencyMicros());

      accumulateBucket(
          rollup,
          new AggregateKey(
              cand.tenantUuid(), routeKey, ev.occurredAt().truncatedTo(ChronoUnit.MINUTES), 60),
          policyUuid,
          allowedDelta,
          deniedDelta,
          costDelta,
          latencyDelta);
      accumulateBucket(
          rollup,
          new AggregateKey(
              cand.tenantUuid(), routeKey, ev.occurredAt().truncatedTo(ChronoUnit.HOURS), 3600),
          policyUuid,
          allowedDelta,
          deniedDelta,
          costDelta,
          latencyDelta);
    }

    Timestamp updatedAt = Timestamp.from(clock.now());
    List<Map.Entry<AggregateKey, AggregateAccumulator>> entries =
        new ArrayList<>(rollup.entrySet());
    jdbc.batchUpdate(
        """
        INSERT INTO usage_aggregates (
            tenant_id, route_key, policy_id, bucket_start, bucket_seconds,
            allowed_count, denied_count, total_cost, total_latency_micros, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (tenant_id, route_key, bucket_start, bucket_seconds)
        DO UPDATE SET
            policy_id = COALESCE(EXCLUDED.policy_id, usage_aggregates.policy_id),
            allowed_count = usage_aggregates.allowed_count + EXCLUDED.allowed_count,
            denied_count = usage_aggregates.denied_count + EXCLUDED.denied_count,
            total_cost = usage_aggregates.total_cost + EXCLUDED.total_cost,
            total_latency_micros = usage_aggregates.total_latency_micros + EXCLUDED.total_latency_micros,
            updated_at = EXCLUDED.updated_at
        """,
        entries,
        500,
        (ps, entry) -> {
          AggregateKey k = entry.getKey();
          AggregateAccumulator acc = entry.getValue();
          ps.setObject(1, k.tenantId());
          ps.setString(2, k.routeKey());
          ps.setObject(3, acc.policyId);
          ps.setTimestamp(4, Timestamp.from(k.bucketStart()));
          ps.setInt(5, k.bucketSeconds());
          ps.setLong(6, acc.allowedCount);
          ps.setLong(7, acc.deniedCount);
          ps.setLong(8, acc.totalCost);
          ps.setLong(9, acc.totalLatencyMicros);
          ps.setTimestamp(10, updatedAt);
        });
  }

  private static void accumulateBucket(
      Map<AggregateKey, AggregateAccumulator> rollup,
      AggregateKey key,
      UUID policyId,
      long allowedDelta,
      long deniedDelta,
      long costDelta,
      long latencyDelta) {
    AggregateAccumulator acc = rollup.computeIfAbsent(key, ignored -> new AggregateAccumulator());
    if (policyId != null) {
      acc.policyId = policyId;
    }
    acc.allowedCount += allowedDelta;
    acc.deniedCount += deniedDelta;
    acc.totalCost += costDelta;
    acc.totalLatencyMicros += latencyDelta;
  }

  private void quarantineEvent(
      String gatewayId, long nodeEpoch, UsageEventInput ev, String reason) {
    String json;
    try {
      json = objectMapper.writeValueAsString(ev);
    } catch (JsonProcessingException ex) {
      json = "{\"eventId\":\"" + (ev.eventId() != null ? ev.eventId() : "unknown") + "\"}";
    }
    String key = gatewayId + ":" + nodeEpoch + ":" + ev.sequenceNo();
    jdbc.update(
        """
        INSERT INTO failed_events (id, source_type, gateway_id, event_key, payload_json, error_reason, retry_count, status, created_at)
        VALUES (?, 'USAGE_EVENT', ?, ?, CAST(? AS jsonb), ?, 0, 'QUARANTINED', ?)
        """,
        UUID.randomUUID(),
        gatewayId,
        key,
        json,
        reason,
        Timestamp.from(clock.now()));
  }

  @Override
  @Transactional(readOnly = true)
  public List<UsageBucket> findRecentBuckets(
      UUID tenantId, UUID policyId, int bucketSeconds, Instant since, Instant until) {
    return jdbc.query(
        """
        SELECT bucket_start, bucket_seconds, SUM(allowed_count) AS allowed_count,
               SUM(denied_count) AS denied_count, SUM(total_cost) AS total_cost
        FROM usage_aggregates
        WHERE tenant_id = ?
          AND (?::uuid IS NULL OR policy_id = ?)
          AND bucket_seconds = ?
          AND bucket_start >= ?
          AND bucket_start <= ?
        GROUP BY bucket_start, bucket_seconds
        ORDER BY bucket_start ASC
        """,
        (rs, i) ->
            new UsageBucket(
                rs.getTimestamp("bucket_start").toInstant(),
                rs.getInt("bucket_seconds"),
                rs.getLong("allowed_count"),
                rs.getLong("denied_count"),
                rs.getLong("total_cost")),
        tenantId,
        policyId,
        policyId,
        bucketSeconds,
        Timestamp.from(since),
        Timestamp.from(until));
  }

  @Transactional(readOnly = true)
  public List<UsageAnalyticsRow> queryUsageAnalytics(
      UUID tenantId, Instant from, Instant to, int bucketSeconds, int page, int size) {
    int limit = Math.min(Math.max(size, 1), 500);
    int offset = Math.max(page, 0) * limit;
    int bucket = bucketSeconds == 3600 ? 3600 : 60;
    return jdbc.query(
        """
        SELECT tenant_id, route_key, policy_id, bucket_start, bucket_seconds,
               allowed_count, denied_count, total_cost, total_latency_micros
        FROM usage_aggregates
        WHERE tenant_id = ? AND bucket_seconds = ? AND bucket_start >= ? AND bucket_start <= ?
        ORDER BY bucket_start DESC
        LIMIT ? OFFSET ?
        """,
        (rs, i) -> {
          long allowed = rs.getLong("allowed_count");
          long denied = rs.getLong("denied_count");
          long totalReq = allowed + denied;
          long totalLat = rs.getLong("total_latency_micros");
          long avgLat = totalReq > 0 ? totalLat / totalReq : 0L;
          String policyRaw = rs.getString("policy_id");
          return new UsageAnalyticsRow(
              UUID.fromString(rs.getString("tenant_id")),
              rs.getString("route_key"),
              policyRaw != null ? UUID.fromString(policyRaw) : null,
              rs.getTimestamp("bucket_start").toInstant(),
              rs.getInt("bucket_seconds"),
              allowed,
              denied,
              rs.getLong("total_cost"),
              avgLat);
        },
        tenantId,
        bucket,
        Timestamp.from(from),
        Timestamp.from(to),
        limit,
        offset);
  }

  @Transactional(readOnly = true)
  public List<FailedEventDto> listFailedEvents(String status, int page, int size) {
    int limit = Math.min(Math.max(size, 1), 200);
    int offset = Math.max(page, 0) * limit;
    String filterStatus = (status == null || status.isBlank()) ? "QUARANTINED" : status.trim();
    return jdbc.query(
        """
        SELECT * FROM failed_events
        WHERE status = ?
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        """,
        (rs, i) -> {
          Timestamp retried = rs.getTimestamp("last_retried_at");
          return new FailedEventDto(
              UUID.fromString(rs.getString("id")),
              rs.getString("source_type"),
              rs.getString("gateway_id"),
              rs.getString("event_key"),
              rs.getString("payload_json"),
              rs.getString("error_reason"),
              rs.getInt("retry_count"),
              rs.getString("status"),
              rs.getTimestamp("created_at").toInstant(),
              retried != null ? retried.toInstant() : null);
        },
        filterStatus,
        limit,
        offset);
  }

  @Transactional
  public boolean replayFailedEvent(UUID id) {
    List<FailedEventDto> rows =
        jdbc.query(
            "SELECT * FROM failed_events WHERE id = ? FOR UPDATE",
            (rs, i) -> {
              Timestamp retried = rs.getTimestamp("last_retried_at");
              return new FailedEventDto(
                  UUID.fromString(rs.getString("id")),
                  rs.getString("source_type"),
                  rs.getString("gateway_id"),
                  rs.getString("event_key"),
                  rs.getString("payload_json"),
                  rs.getString("error_reason"),
                  rs.getInt("retry_count"),
                  rs.getString("status"),
                  rs.getTimestamp("created_at").toInstant(),
                  retried != null ? retried.toInstant() : null);
            },
            id);
    if (rows.isEmpty()) {
      throw new ResourceNotFoundException("Failed event not found: " + id);
    }
    FailedEventDto failed = rows.getFirst();
    if ("REPLAYED".equals(failed.status())) {
      return true;
    }

    UsageEventInput input;
    try {
      input = objectMapper.readValue(failed.payloadJson(), UsageEventInput.class);
    } catch (JsonProcessingException ex) {
      jdbc.update(
          "UPDATE failed_events SET retry_count = retry_count + 1, last_retried_at = ?, error_reason = ? WHERE id = ?",
          Timestamp.from(clock.now()),
          "Deserialization error on replay: " + ex.getMessage(),
          id);
      return false;
    }

    String err = validateEvent(failed.gatewayId(), input.nodeEpoch(), input);
    if (err != null || policyLookup.findTenantStatus(UUID.fromString(input.tenantId())).isEmpty()) {
      jdbc.update(
          "UPDATE failed_events SET retry_count = retry_count + 1, last_retried_at = ?, error_reason = ? WHERE id = ?",
          Timestamp.from(clock.now()),
          err != null ? err : "Tenant still missing on replay",
          id);
      return false;
    }

    int inserted =
        jdbc.update(
            """
            INSERT INTO usage_dedup_keys (gateway_id, node_epoch, sequence_no, occurred_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (gateway_id, node_epoch, sequence_no) DO NOTHING
            """,
            failed.gatewayId(),
            input.nodeEpoch(),
            input.sequenceNo(),
            Timestamp.from(input.occurredAt()));
    if (inserted == 1) {
      String evId =
          (input.eventId() != null && !input.eventId().isBlank())
              ? input.eventId()
              : failed.gatewayId() + ":" + input.nodeEpoch() + ":" + input.sequenceNo();
      persistUsageAndAggregatesBatch(
          List.of(
              new ValidatedEvent(
                  evId,
                  failed.gatewayId(),
                  input.nodeEpoch(),
                  input.sequenceNo(),
                  UUID.fromString(input.tenantId()),
                  input)));
    }
    jdbc.update(
        "UPDATE failed_events SET status = 'REPLAYED', retry_count = retry_count + 1, last_retried_at = ? WHERE id = ?",
        Timestamp.from(clock.now()),
        id);
    return true;
  }

  private static String validateEvent(String gatewayId, long epoch, UsageEventInput ev) {
    if (gatewayId == null || gatewayId.isBlank() || epoch < 1 || ev.sequenceNo() < 1) {
      return "Invalid gatewayId, nodeEpoch, or sequenceNo";
    }
    if (ev.cost() < 0) {
      return "Negative cost";
    }
    if (ev.occurredAt() == null) {
      return "Missing occurredAt";
    }
    try {
      UUID.fromString(ev.tenantId());
    } catch (Exception ex) {
      return "Invalid tenantId UUID: " + ev.tenantId();
    }
    return null;
  }

  private static UUID parseOptionalUuid(String raw) {
    if (raw == null || raw.isBlank()) {
      return null;
    }
    try {
      return UUID.fromString(raw.trim());
    } catch (IllegalArgumentException ex) {
      return null;
    }
  }
}
