package com.sentinel.arbiter.rbacabac;

import com.sentinel.arbiter.common.exception.ConflictException;
import com.sentinel.arbiter.common.exception.ResourceNotFoundException;
import com.sentinel.arbiter.common.exception.ValidationException;
import com.sentinel.arbiter.common.model.ClientStatus;
import com.sentinel.arbiter.common.port.AuditLogPort;
import com.sentinel.arbiter.common.port.OutboxPublisherPort;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.proto.v1.RevocationEntry;
import java.security.SecureRandom;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Manages tenant-scoped OAuth2 client identities, BCrypt-hashed secrets, zero-downtime secret
 * rotation, and revocation propagation.
 */
@Service
public class ApiClientService {

  private static final SecureRandom RANDOM = new SecureRandom();

  private final JdbcTemplate jdbc;
  private final PasswordEncoder passwordEncoder;
  private final OutboxPublisherPort outboxPublisher;
  private final AuditLogPort auditLog;
  private final TimeProvider clock;

  public ApiClientService(
      JdbcTemplate jdbc,
      PasswordEncoder passwordEncoder,
      OutboxPublisherPort outboxPublisher,
      AuditLogPort auditLog,
      TimeProvider clock) {
    this.jdbc = jdbc;
    this.passwordEncoder = passwordEncoder;
    this.outboxPublisher = outboxPublisher;
    this.auditLog = auditLog;
    this.clock = clock;
  }

  public record ProvisionedClient(ApiClientDto client, String plainClientSecret) {}

  @Transactional
  public ProvisionedClient createClient(
      UUID tenantId, String clientName, String scopes, String actorId, String traceId) {
    if (clientName == null || clientName.isBlank() || clientName.length() > 160) {
      throw new ValidationException("clientName must be 1..160 characters");
    }
    Integer tenantCount =
        jdbc.queryForObject("SELECT COUNT(*) FROM tenants WHERE id = ?", Integer.class, tenantId);
    if (tenantCount == null || tenantCount == 0) {
      throw new ResourceNotFoundException("Tenant not found: " + tenantId);
    }

    UUID id = UUID.randomUUID();
    String clientId = "sc_" + randomToken(12);
    String plainSecret = "ss_" + randomToken(24);
    String hash = passwordEncoder.encode(plainSecret);
    String effectiveScopes =
        (scopes == null || scopes.isBlank()) ? "api:read api:write" : scopes.trim();
    Instant now = clock.now();

    jdbc.update(
        """
        INSERT INTO api_clients (
            id, tenant_id, client_id, client_name, client_secret_hash, secret_version,
            scopes, status, version, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 1, ?, 'ACTIVE', 0, ?, ?)
        """,
        id,
        tenantId,
        clientId,
        clientName.trim(),
        hash,
        effectiveScopes,
        Timestamp.from(now),
        Timestamp.from(now));

    ApiClientDto dto = getClient(tenantId, id);
    auditLog.record(
        new AuditLogPort.AuditEntry(
            tenantId,
            actorId,
            "ADMIN",
            "CLIENT_CREATE",
            "API_CLIENT",
            id.toString(),
            "SUCCESS",
            traceId,
            null,
            null,
            Map.of("clientId", clientId, "scopes", effectiveScopes)));
    return new ProvisionedClient(dto, plainSecret);
  }

  @Transactional
  public ProvisionedClient rotateSecret(
      UUID tenantId, UUID clientUuid, Duration gracePeriod, String actorId, String traceId) {
    ApiClientDto existing = getClient(tenantId, clientUuid);
    if (existing.status() != ClientStatus.ACTIVE) {
      throw new ConflictException("Cannot rotate secret for revoked client");
    }

    String currentHash =
        jdbc.queryForObject(
            "SELECT client_secret_hash FROM api_clients WHERE id = ? FOR UPDATE",
            String.class,
            clientUuid);
    Instant now = clock.now();
    Duration effectiveGrace = gracePeriod != null ? gracePeriod : Duration.ofMinutes(15);
    Instant graceExpiry = now.plus(effectiveGrace);

    String newPlainSecret = "ss_" + randomToken(24);
    String newHash = passwordEncoder.encode(newPlainSecret);

    jdbc.update(
        """
        UPDATE api_clients
        SET previous_secret_hash = ?, previous_secret_expires_at = ?, client_secret_hash = ?,
            secret_version = secret_version + 1, version = version + 1, updated_at = ?
        WHERE id = ?
        """,
        currentHash,
        Timestamp.from(graceExpiry),
        newHash,
        Timestamp.from(now),
        clientUuid);

    ApiClientDto updated = getClient(tenantId, clientUuid);
    auditLog.record(
        new AuditLogPort.AuditEntry(
            tenantId,
            actorId,
            "ADMIN",
            "CLIENT_SECRET_ROTATE",
            "API_CLIENT",
            clientUuid.toString(),
            "SUCCESS",
            traceId,
            null,
            null,
            Map.of(
                "secretVersion",
                updated.secretVersion(),
                "graceSeconds",
                effectiveGrace.toSeconds())));
    return new ProvisionedClient(updated, newPlainSecret);
  }

  @Transactional
  public void revokeClient(
      UUID tenantId, UUID clientUuid, String reason, String actorId, String traceId) {
    ApiClientDto existing = getClient(tenantId, clientUuid);
    Instant now = clock.now();
    Instant expiresAt = now.plus(Duration.ofHours(24));
    String cleanReason = (reason == null || reason.isBlank()) ? "REVOKED_BY_ADMIN" : reason.trim();

    jdbc.update(
        """
        UPDATE api_clients
        SET status = 'REVOKED', revoked_at = ?, version = version + 1, updated_at = ?
        WHERE id = ? AND tenant_id = ?
        """,
        Timestamp.from(now),
        Timestamp.from(now),
        clientUuid,
        tenantId);

    UUID revId = UUID.randomUUID();
    jdbc.update(
        """
        INSERT INTO revoked_tokens (revocation_id, tenant_id, client_id, token_jti, reason, revoked_at, expires_at)
        VALUES (?, ?, ?, NULL, ?, ?, ?)
        """,
        revId,
        tenantId,
        existing.clientId(),
        cleanReason,
        Timestamp.from(now),
        Timestamp.from(expiresAt));

    outboxPublisher.enqueue(
        "TOKEN_REVOKED",
        "REVOCATION",
        revId.toString(),
        tenantId,
        Map.of(
            "revocationId",
            revId.toString(),
            "tenantId",
            tenantId.toString(),
            "clientId",
            existing.clientId(),
            "tokenJti",
            "",
            "reason",
            cleanReason,
            "revokedAt",
            now.toString(),
            "expiresAt",
            expiresAt.toString()));

    auditLog.record(
        new AuditLogPort.AuditEntry(
            tenantId,
            actorId,
            "ADMIN",
            "CLIENT_REVOKE",
            "API_CLIENT",
            clientUuid.toString(),
            "SUCCESS",
            traceId,
            null,
            null,
            Map.of("clientId", existing.clientId(), "reason", cleanReason)));
  }

  @Transactional
  public void revokeTokenJti(
      UUID tenantId, String jti, Instant expiresAt, String reason, String actorId, String traceId) {
    if (jti == null || jti.isBlank()) {
      throw new ValidationException("token jti must not be blank");
    }
    Instant now = clock.now();
    Instant effectiveExp = expiresAt != null ? expiresAt : now.plus(Duration.ofHours(1));
    String cleanReason = (reason == null || reason.isBlank()) ? "TOKEN_JTI_REVOKED" : reason.trim();
    UUID revId = UUID.randomUUID();

    jdbc.update(
        """
        INSERT INTO revoked_tokens (revocation_id, tenant_id, client_id, token_jti, reason, revoked_at, expires_at)
        VALUES (?, ?, NULL, ?, ?, ?, ?)
        """,
        revId,
        tenantId,
        jti.trim(),
        cleanReason,
        Timestamp.from(now),
        Timestamp.from(effectiveExp));

    outboxPublisher.enqueue(
        "TOKEN_REVOKED",
        "REVOCATION",
        revId.toString(),
        tenantId,
        Map.of(
            "revocationId",
            revId.toString(),
            "tenantId",
            tenantId != null ? tenantId.toString() : "",
            "clientId",
            "",
            "tokenJti",
            jti.trim(),
            "reason",
            cleanReason,
            "revokedAt",
            now.toString(),
            "expiresAt",
            effectiveExp.toString()));

    auditLog.record(
        new AuditLogPort.AuditEntry(
            tenantId,
            actorId,
            "ADMIN",
            "TOKEN_REVOKE",
            "JWT",
            jti.trim(),
            "SUCCESS",
            traceId,
            null,
            null,
            Map.of("reason", cleanReason)));
  }

  @Transactional(readOnly = true)
  public ApiClientDto getClient(UUID tenantId, UUID clientUuid) {
    List<ApiClientDto> found =
        jdbc.query(
            "SELECT * FROM api_clients WHERE id = ? AND tenant_id = ?",
            (rs, i) -> {
              Timestamp revoked = rs.getTimestamp("revoked_at");
              return new ApiClientDto(
                  UUID.fromString(rs.getString("id")),
                  UUID.fromString(rs.getString("tenant_id")),
                  rs.getString("client_id"),
                  rs.getString("client_name"),
                  rs.getLong("secret_version"),
                  rs.getString("scopes"),
                  ClientStatus.valueOf(rs.getString("status")),
                  revoked != null ? revoked.toInstant() : null,
                  rs.getTimestamp("created_at").toInstant(),
                  rs.getTimestamp("updated_at").toInstant());
            },
            clientUuid,
            tenantId);
    if (found.isEmpty()) {
      throw new ResourceNotFoundException("API client not found: " + clientUuid);
    }
    return found.getFirst();
  }

  @Transactional(readOnly = true)
  public List<ApiClientDto> listClients(UUID tenantId) {
    return jdbc.query(
        "SELECT * FROM api_clients WHERE tenant_id = ? ORDER BY created_at DESC",
        (rs, i) -> {
          Timestamp revoked = rs.getTimestamp("revoked_at");
          return new ApiClientDto(
              UUID.fromString(rs.getString("id")),
              UUID.fromString(rs.getString("tenant_id")),
              rs.getString("client_id"),
              rs.getString("client_name"),
              rs.getLong("secret_version"),
              rs.getString("scopes"),
              ClientStatus.valueOf(rs.getString("status")),
              revoked != null ? revoked.toInstant() : null,
              rs.getTimestamp("created_at").toInstant(),
              rs.getTimestamp("updated_at").toInstant());
        },
        tenantId);
  }

  @Transactional(readOnly = true)
  public List<RevocationEntry> listActiveRevocations() {
    Instant now = clock.now();
    return jdbc.query(
        "SELECT * FROM revoked_tokens WHERE expires_at > ?",
        (rs, i) ->
            RevocationEntry.newBuilder()
                .setRevocationId(rs.getString("revocation_id"))
                .setTenantId(rs.getString("tenant_id") != null ? rs.getString("tenant_id") : "")
                .setClientId(rs.getString("client_id") != null ? rs.getString("client_id") : "")
                .setTokenJti(rs.getString("token_jti") != null ? rs.getString("token_jti") : "")
                .setRevokedAt(TimeProvider.toProto(rs.getTimestamp("revoked_at").toInstant()))
                .setExpiresAt(TimeProvider.toProto(rs.getTimestamp("expires_at").toInstant()))
                .setReason(rs.getString("reason"))
                .build(),
        Timestamp.from(now));
  }

  private static String randomToken(int bytesLen) {
    byte[] buf = new byte[bytesLen];
    RANDOM.nextBytes(buf);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(buf);
  }
}
