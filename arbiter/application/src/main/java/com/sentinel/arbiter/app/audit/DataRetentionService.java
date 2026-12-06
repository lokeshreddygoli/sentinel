package com.sentinel.arbiter.app.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.arbiter.app.config.SentinelProperties;
import com.sentinel.arbiter.common.time.TimeProvider;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Handles PostgreSQL retention policies and portable gzip-compressed JSONL historical exports
 * without requiring S3, Parquet, or external archival engines.
 */
@Service
public class DataRetentionService {

  private final JdbcTemplate jdbc;
  private final ObjectMapper objectMapper;
  private final TimeProvider clock;
  private final SentinelProperties properties;

  public DataRetentionService(
      JdbcTemplate jdbc,
      ObjectMapper objectMapper,
      TimeProvider clock,
      SentinelProperties properties) {
    this.jdbc = jdbc;
    this.objectMapper = objectMapper;
    this.clock = clock;
    this.properties = properties;
  }

  public record RetentionExportResult(
      String exportFilePath, long exportedUsageRows, long purgedUsageRows, long purgedDedupRows) {}

  @Scheduled(cron = "${sentinel.retention.cron:0 0 2 * * *}")
  public void scheduledMaintenance() throws IOException {
    int days =
        properties.retention() != null && properties.retention().retentionDays() > 0
            ? properties.retention().retentionDays()
            : 30;
    Instant cutoff = clock.now().minus(days, ChronoUnit.DAYS);
    jdbc.execute("SELECT ensure_monthly_partitions((CURRENT_DATE + INTERVAL '1 month')::DATE)");
    jdbc.execute("SELECT ensure_monthly_partitions((CURRENT_DATE + INTERVAL '2 month')::DATE)");
    archiveAndPurgeOlderThan(cutoff, true);
  }

  @Transactional
  public RetentionExportResult archiveAndPurgeOlderThan(Instant cutoff, boolean purge)
      throws IOException {
    Path dir =
        Path.of(
            properties.retention() != null && properties.retention().archiveDir() != null
                ? properties.retention().archiveDir()
                : "./data/archives");
    Files.createDirectories(dir);
    Path outFile = dir.resolve("usage-archive-" + clock.now().getEpochSecond() + ".jsonl.gz");

    long exported;
    try (OutputStream fos = Files.newOutputStream(outFile);
        GZIPOutputStream gzip = new GZIPOutputStream(fos);
        BufferedWriter writer =
            new BufferedWriter(new OutputStreamWriter(gzip, StandardCharsets.UTF_8))) {
      exported = writeUsageJsonLines(null, Instant.EPOCH, cutoff, writer);
    }

    long purgedUsage = 0;
    long purgedDedup = 0;
    if (purge && exported > 0) {
      purgedUsage =
          jdbc.update("DELETE FROM usage_events WHERE occurred_at < ?", Timestamp.from(cutoff));
      purgedDedup =
          jdbc.update("DELETE FROM usage_dedup_keys WHERE occurred_at < ?", Timestamp.from(cutoff));
    }
    return new RetentionExportResult(
        outFile.toAbsolutePath().toString(), exported, purgedUsage, purgedDedup);
  }

  @Transactional(readOnly = true)
  public long streamCompressedUsageExport(UUID tenantId, Instant from, Instant to, OutputStream out)
      throws IOException {
    try (GZIPOutputStream gzip = new GZIPOutputStream(out);
        BufferedWriter writer =
            new BufferedWriter(new OutputStreamWriter(gzip, StandardCharsets.UTF_8))) {
      return writeUsageJsonLines(tenantId, from, to, writer);
    }
  }

  private long writeUsageJsonLines(UUID tenantId, Instant from, Instant to, BufferedWriter writer) {
    AtomicLong count = new AtomicLong(0);
    jdbc.query(
        """
        SELECT event_id, gateway_id, node_epoch, sequence_no, tenant_id, route_id, policy_id,
               lease_id, cost, allowed, status_code, critical, latency_micros, trace_id, request_id, occurred_at
        FROM usage_events
        WHERE (?::uuid IS NULL OR tenant_id = ?)
          AND occurred_at >= ? AND occurred_at <= ?
        ORDER BY occurred_at ASC
        """,
        rs -> {
          Map<String, Object> row = new LinkedHashMap<>();
          row.put("eventId", rs.getString("event_id"));
          row.put("gatewayId", rs.getString("gateway_id"));
          row.put("nodeEpoch", rs.getLong("node_epoch"));
          row.put("sequenceNo", rs.getLong("sequence_no"));
          row.put("tenantId", rs.getString("tenant_id"));
          row.put("routeId", rs.getString("route_id"));
          row.put("policyId", rs.getString("policy_id"));
          row.put("leaseId", rs.getString("lease_id"));
          row.put("cost", rs.getLong("cost"));
          row.put("allowed", rs.getBoolean("allowed"));
          row.put("statusCode", rs.getInt("status_code"));
          row.put("critical", rs.getBoolean("critical"));
          row.put("latencyMicros", rs.getLong("latency_micros"));
          row.put("traceId", rs.getString("trace_id"));
          row.put("requestId", rs.getString("request_id"));
          row.put("occurredAt", rs.getTimestamp("occurred_at").toInstant().toString());
          try {
            writer.write(objectMapper.writeValueAsString(row));
            writer.newLine();
            count.incrementAndGet();
          } catch (IOException ex) {
            throw new IllegalStateException("Failed writing usage archive line", ex);
          }
        },
        tenantId,
        tenantId,
        Timestamp.from(from),
        Timestamp.from(to));
    return count.get();
  }
}
