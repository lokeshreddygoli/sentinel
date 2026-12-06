package com.sentinel.arbiter.leasemanager;

import com.sentinel.arbiter.common.exception.ResourceNotFoundException;
import com.sentinel.arbiter.common.exception.ValidationException;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.LeaseStatus;
import com.sentinel.arbiter.common.model.TenantStatus;
import com.sentinel.arbiter.common.port.ForecastSizingPort;
import com.sentinel.arbiter.common.port.PolicyLookupPort;
import com.sentinel.arbiter.common.port.PolicyLookupPort.PolicyView;
import com.sentinel.arbiter.common.time.TimeProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional PostgreSQL lease ledger preserving strict and bounded quota conservation across
 * distributed gateways, restarts, policy transitions, and lease expirations.
 */
@Service
public class LeaseManagerService {

  private static final Duration DEFAULT_LEASE_TTL = Duration.ofSeconds(30);
  private static final Duration DEFAULT_EXPIRY_GRACE = Duration.ofSeconds(5);

  private final JdbcTemplate jdbc;
  private final PolicyLookupPort policyLookup;
  private final ForecastSizingPort forecastSizing;
  private final TimeProvider clock;
  private final Counter leaseFailuresCounter;
  private final Counter leaseExpiredCounter;

  public LeaseManagerService(
      JdbcTemplate jdbc,
      PolicyLookupPort policyLookup,
      ForecastSizingPort forecastSizing,
      TimeProvider clock,
      MeterRegistry meterRegistry) {
    this.jdbc = jdbc;
    this.policyLookup = policyLookup;
    this.forecastSizing = forecastSizing;
    this.clock = clock;
    this.leaseFailuresCounter = meterRegistry.counter("sentinel.arbiter.lease.allocation.failures");
    this.leaseExpiredCounter = meterRegistry.counter("sentinel.arbiter.lease.expired");
  }

  public record RegisterResult(boolean registered, long fencedPriorLeases, Instant serverTime) {}

  public record AcquireCommand(
      String gatewayId,
      long nodeEpoch,
      UUID tenantId,
      UUID routeId,
      UUID policyId,
      long policyVersion,
      long requestedAmount,
      String idempotencyKey) {}

  public record AcquireResult(
      boolean granted,
      boolean exhausted,
      QuotaLeaseDto lease,
      long windowRemainingPool,
      long retryAfterMs,
      String rejectionReason,
      long currentPolicyVersion) {}

  public record RenewCommand(
      UUID leaseId,
      String gatewayId,
      long nodeEpoch,
      long fencingToken,
      long consumedSoFar,
      long standbyConsumed,
      long uncertainLoaned,
      long additionalRequested,
      String idempotencyKey) {}

  public record RenewResult(
      boolean renewed,
      boolean exhausted,
      boolean fenced,
      QuotaLeaseDto lease,
      long retryAfterMs,
      String rejectionReason,
      long currentPolicyVersion) {}

  public record ReleaseCommand(
      UUID leaseId,
      String gatewayId,
      long nodeEpoch,
      long fencingToken,
      long finalConsumed,
      long standbyConsumed,
      long uncertainLoaned,
      String idempotencyKey) {}

  public record ReleaseResult(
      boolean released, long returnedAmount, long settledConsumed, String rejectionReason) {}

  @Transactional
  public RegisterResult registerGateway(
      String gatewayId, long nodeEpoch, String advertiseAddr, String peerRpcAddr, String version) {
    if (gatewayId == null || gatewayId.isBlank() || nodeEpoch < 1) {
      throw new ValidationException("gatewayId must be non-blank and nodeEpoch >= 1");
    }
    Instant now = clock.now();
    Timestamp ts = Timestamp.from(now);

    jdbc.update(
        """
        INSERT INTO gateway_nodes (gateway_id, current_epoch, advertise_addr, peer_rpc_addr, version, status, last_seen_at, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, 'ACTIVE', ?, ?, ?)
        ON CONFLICT (gateway_id) DO NOTHING
        """,
        gatewayId,
        nodeEpoch,
        nonEmpty(advertiseAddr, gatewayId),
        nonEmpty(peerRpcAddr, advertiseAddr),
        version != null ? version : "1.0.0",
        ts,
        ts,
        ts);

    Long existingEpoch =
        jdbc.queryForObject(
            "SELECT current_epoch FROM gateway_nodes WHERE gateway_id = ? FOR UPDATE",
            Long.class,
            gatewayId);

    if (existingEpoch != null && nodeEpoch < existingEpoch) {
      throw new ValidationException(
          "Stale gateway node_epoch " + nodeEpoch + " < registered " + existingEpoch);
    }

    long fencedCount = 0;
    if (existingEpoch != null && nodeEpoch > existingEpoch) {
      fencedCount = fencePriorEpochLeasesLocked(gatewayId, nodeEpoch, now);
    }

    jdbc.update(
        """
        UPDATE gateway_nodes
        SET current_epoch = ?, advertise_addr = ?, peer_rpc_addr = ?, version = ?, status = 'ACTIVE', last_seen_at = ?, updated_at = ?
        WHERE gateway_id = ?
        """,
        nodeEpoch,
        nonEmpty(advertiseAddr, gatewayId),
        nonEmpty(peerRpcAddr, advertiseAddr),
        version != null ? version : "1.0.0",
        ts,
        ts,
        gatewayId);

    return new RegisterResult(true, fencedCount, now);
  }

  @Transactional(readOnly = true)
  public boolean isGatewayEpochCurrent(String gatewayId, long nodeEpoch) {
    if (gatewayId == null || gatewayId.isBlank() || nodeEpoch < 1) {
      return false;
    }
    Long current =
        jdbc.query(
            "SELECT current_epoch FROM gateway_nodes WHERE gateway_id = ?",
            rs -> rs.next() ? rs.getLong(1) : null,
            gatewayId);
    return current != null && current == nodeEpoch;
  }

  @Transactional
  public void recordPolicyAck(String gatewayId, long nodeEpoch, long appliedSeq) {
    jdbc.update(
        """
        UPDATE gateway_nodes
        SET last_applied_policy_seq = GREATEST(last_applied_policy_seq, ?), last_seen_at = ?, updated_at = ?
        WHERE gateway_id = ? AND current_epoch = ?
        """,
        appliedSeq,
        Timestamp.from(clock.now()),
        Timestamp.from(clock.now()),
        gatewayId,
        nodeEpoch);
  }

  @Transactional
  public AcquireResult acquireLease(AcquireCommand cmd) {
    if (cmd.idempotencyKey() == null || cmd.idempotencyKey().isBlank()) {
      leaseFailuresCounter.increment();
      throw new ValidationException("idempotencyKey is required");
    }

    TenantStatus tenantStatus =
        policyLookup
            .findTenantStatus(cmd.tenantId())
            .orElseThrow(
                () -> new ResourceNotFoundException("Tenant not found: " + cmd.tenantId()));
    if (tenantStatus != TenantStatus.ACTIVE) {
      leaseFailuresCounter.increment();
      return new AcquireResult(false, false, null, 0, 5000, "TENANT_SUSPENDED", 0L);
    }

    PolicyView policy =
        policyLookup
            .findPolicy(cmd.policyId())
            .filter(p -> p.tenantId().equals(cmd.tenantId()) && p.enabled() && !p.deleted())
            .orElseThrow(
                () -> new ResourceNotFoundException("Active policy not found: " + cmd.policyId()));

    Instant now = clock.now();
    if (policy.effectiveFrom() != null && now.isBefore(policy.effectiveFrom())) {
      leaseFailuresCounter.increment();
      long retryAfter =
          Math.max(
              250L, Math.min(30_000L, Duration.between(now, policy.effectiveFrom()).toMillis()));
      return new AcquireResult(
          false, false, null, 0L, retryAfter, "POLICY_NOT_YET_EFFECTIVE", policy.version());
    }

    if (cmd.policyVersion() != policy.version()) {
      leaseFailuresCounter.increment();
      return new AcquireResult(
          false, false, null, 0, 250, "POLICY_VERSION_MISMATCH", policy.version());
    }

    Long registeredEpoch =
        jdbc.query(
            "SELECT current_epoch FROM gateway_nodes WHERE gateway_id = ? FOR UPDATE",
            rs -> rs.next() ? rs.getLong(1) : null,
            cmd.gatewayId());
    if (registeredEpoch == null || registeredEpoch != cmd.nodeEpoch()) {
      leaseFailuresCounter.increment();
      return new AcquireResult(
          false, false, null, 0, 1000, "GATEWAY_EPOCH_MISMATCH", policy.version());
    }

    // Idempotent replay check protected by gateway row lock above before mutating window pool.
    List<QuotaLeaseDto> existing =
        jdbc.query(
            LEASE_SELECT_JOIN
                + " WHERE l.gateway_id = ? AND l.node_epoch = ? AND l.idempotency_key = ?",
            LeaseManagerService::mapLeaseRow,
            cmd.gatewayId(),
            cmd.nodeEpoch(),
            cmd.idempotencyKey());
    if (!existing.isEmpty()) {
      QuotaLeaseDto lease = existing.getFirst();
      Long rem =
          jdbc.queryForObject(
              "SELECT available_pool FROM quota_windows WHERE id = ?",
              Long.class,
              lease.windowId());
      return new AcquireResult(true, false, lease, rem != null ? rem : 0L, 0, "", policy.version());
    }

    // Serialize quota window selection/creation per policy so window duration changes never create
    // overlapping [window_start, window_end) intervals.
    jdbc.queryForObject(
        "SELECT id FROM rate_limit_policies WHERE id = ? FOR UPDATE",
        UUID.class,
        policy.policyId());

    QuotaWindowRow window = findOrCreateNonOverlappingWindowLocked(cmd.tenantId(), policy, now);

    if (window.availablePool <= 0) {
      long retryAfter = Math.max(250L, Duration.between(now, window.windowEnd).toMillis());
      return new AcquireResult(
          false, true, null, 0L, retryAfter, "QUOTA_EXHAUSTED", policy.version());
    }

    Integer activeGateways =
        jdbc.queryForObject(
            "SELECT COUNT(*) FROM gateway_nodes WHERE status = 'ACTIVE' AND last_seen_at >= ?",
            Integer.class,
            Timestamp.from(now.minusSeconds(120)));
    int gwCount = Math.max(1, activeGateways != null ? activeGateways : 1);

    var rec =
        forecastSizing.recommendLeaseSize(
            cmd.tenantId(),
            policy.policyId(),
            cmd.requestedAmount(),
            window.availablePool,
            policy.quotaLimit(),
            gwCount,
            now);

    long grant = Math.max(1L, Math.min(window.availablePool, rec.recommendedAmount()));
    long remainingAfterGrant = window.availablePool - grant;

    long standby = 0L;
    if (policy.enforcementMode() != EnforcementMode.STRICT && remainingAfterGrant > 0) {
      long overshootTotal =
          policy.enforcementMode().authorizedBudget(policy.quotaLimit()) - policy.quotaLimit();
      long fairStandby = Math.max(0L, overshootTotal / gwCount);
      standby = Math.min(remainingAfterGrant, fairStandby);
    }

    long totalReserved = grant + standby;
    Instant expiresAt = now.plus(DEFAULT_LEASE_TTL);
    if (expiresAt.isAfter(window.windowEnd)) {
      expiresAt = window.windowEnd;
    }

    jdbc.update(
        """
        UPDATE quota_windows
        SET available_pool = available_pool - ?, active_leased = active_leased + ?, updated_at = ?
        WHERE id = ?
        """,
        totalReserved,
        totalReserved,
        Timestamp.from(now),
        window.id);

    UUID leaseId = UUID.randomUUID();
    jdbc.update(
        """
        INSERT INTO quota_leases (
            lease_id, window_id, tenant_id, route_id, policy_id, policy_version,
            gateway_id, node_epoch, allocated_amount, standby_allowance,
            last_reported_consumed, standby_consumed, uncertain_loaned, status, idempotency_key, issued_at, expires_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, 'ACTIVE', ?, ?, ?)
        """,
        leaseId,
        window.id,
        cmd.tenantId(),
        cmd.routeId() != null ? cmd.routeId() : policy.routeId(),
        policy.policyId(),
        policy.version(),
        cmd.gatewayId(),
        cmd.nodeEpoch(),
        grant,
        standby,
        cmd.idempotencyKey(),
        Timestamp.from(now),
        Timestamp.from(expiresAt));

    QuotaLeaseDto created =
        jdbc.queryForObject(
            LEASE_SELECT_JOIN + " WHERE l.lease_id = ?", LeaseManagerService::mapLeaseRow, leaseId);
    jdbc.update(
        "UPDATE gateway_nodes SET last_seen_at = ?, updated_at = ? WHERE gateway_id = ?",
        Timestamp.from(now),
        Timestamp.from(now),
        cmd.gatewayId());
    return new AcquireResult(
        true, false, created, window.availablePool - totalReserved, 0, "", policy.version());
  }

  /**
   * Acquires row lock on quota_leases BEFORE evaluating lease_renew_operations so concurrent
   * retries with identical (lease_id, idempotency_key) serialize cleanly inside one transaction.
   */
  @Transactional
  public RenewResult renewLease(RenewCommand cmd) {
    String idemKey =
        (cmd.idempotencyKey() != null && !cmd.idempotencyKey().isBlank())
            ? cmd.idempotencyKey().trim()
            : null;

    List<QuotaLeaseDto> found =
        jdbc.query(
            LEASE_SELECT_JOIN + " WHERE l.lease_id = ? FOR UPDATE OF l",
            LeaseManagerService::mapLeaseRow,
            cmd.leaseId());
    if (found.isEmpty()) {
      return new RenewResult(false, false, true, null, 0, "LEASE_NOT_FOUND", 0L);
    }
    QuotaLeaseDto lease = found.getFirst();

    if (idemKey != null) {
      List<RenewResult> prior =
          jdbc.query(
              """
              SELECT renewed, exhausted, fenced, rejection_reason
              FROM lease_renew_operations
              WHERE lease_id = ? AND idempotency_key = ?
              """,
              (rs, i) ->
                  new RenewResult(
                      rs.getBoolean("renewed"),
                      rs.getBoolean("exhausted"),
                      rs.getBoolean("fenced"),
                      lease,
                      0,
                      rs.getString("rejection_reason") != null
                          ? rs.getString("rejection_reason")
                          : "",
                      lease.policyVersion()),
              cmd.leaseId(),
              idemKey);
      if (!prior.isEmpty()) {
        return prior.getFirst();
      }
    }

    if (!lease.gatewayId().equals(cmd.gatewayId())
        || lease.nodeEpoch() != cmd.nodeEpoch()
        || lease.fencingToken() != cmd.fencingToken()
        || lease.status() != LeaseStatus.ACTIVE) {
      return recordRenewResult(
          cmd.leaseId(),
          idemKey,
          false,
          false,
          true,
          0L,
          lease.allocatedAmount(),
          lease.expiresAt(),
          "LEASE_FENCED_OR_INACTIVE",
          lease,
          lease.policyVersion());
    }

    TenantStatus tenantStatus =
        policyLookup.findTenantStatus(lease.tenantId()).orElse(TenantStatus.SUSPENDED);
    if (tenantStatus != TenantStatus.ACTIVE) {
      return recordRenewResult(
          cmd.leaseId(),
          idemKey,
          false,
          false,
          true,
          0L,
          lease.allocatedAmount(),
          lease.expiresAt(),
          "TENANT_SUSPENDED",
          lease,
          lease.policyVersion());
    }
    var activePolicyOpt =
        policyLookup.findPolicy(lease.policyId()).filter(p -> p.enabled() && !p.deleted());
    if (activePolicyOpt.isEmpty()) {
      return recordRenewResult(
          cmd.leaseId(),
          idemKey,
          false,
          false,
          true,
          0L,
          lease.allocatedAmount(),
          lease.expiresAt(),
          "POLICY_DISABLED",
          lease,
          lease.policyVersion());
    }

    PolicyView activePolicy = activePolicyOpt.get();
    if (activePolicy.version() != lease.policyVersion()) {
      return recordRenewResult(
          cmd.leaseId(),
          idemKey,
          false,
          false,
          true,
          0L,
          lease.allocatedAmount(),
          lease.expiresAt(),
          "POLICY_VERSION_CHANGED",
          lease,
          activePolicy.version());
    }

    QuotaWindowRow window =
        jdbc.queryForObject(
            "SELECT * FROM quota_windows WHERE id = ? FOR UPDATE",
            LeaseManagerService::mapWindowRow,
            lease.windowId());

    Instant now = clock.now();
    if (!now.isBefore(window.windowEnd) || !now.isBefore(lease.expiresAt())) {
      return recordRenewResult(
          cmd.leaseId(),
          idemKey,
          false,
          true,
          true,
          0L,
          lease.allocatedAmount(),
          lease.expiresAt(),
          "LEASE_OR_WINDOW_EXPIRED",
          lease,
          activePolicy.version());
    }

    long totalHeld = lease.allocatedAmount() + lease.standbyAllowance();
    long reportedTotal = cmd.consumedSoFar() + Math.max(0L, cmd.standbyConsumed());
    long uncertainLoaned = Math.max(0L, cmd.uncertainLoaned());
    if (reportedTotal < lease.lastReportedConsumed()
        || cmd.standbyConsumed() < lease.standbyConsumed()
        || reportedTotal + uncertainLoaned > totalHeld) {
      throw new ValidationException(
          "Invalid consumedSoFar/standby/loan values for lease " + cmd.leaseId());
    }

    long extraGrant = Math.min(Math.max(0L, cmd.additionalRequested()), window.availablePool);
    Instant newExpiry = now.plus(DEFAULT_LEASE_TTL);
    if (newExpiry.isAfter(window.windowEnd)) {
      newExpiry = window.windowEnd;
    }

    if (extraGrant > 0) {
      jdbc.update(
          """
          UPDATE quota_windows
          SET available_pool = available_pool - ?, active_leased = active_leased + ?, updated_at = ?
          WHERE id = ?
          """,
          extraGrant,
          extraGrant,
          Timestamp.from(now),
          window.id);
    }

    jdbc.update(
        """
        UPDATE quota_leases
        SET allocated_amount = allocated_amount + ?,
            last_reported_consumed = ?,
            standby_consumed = ?,
            uncertain_loaned = ?,
            expires_at = ?
        WHERE lease_id = ?
        """,
        extraGrant,
        reportedTotal,
        Math.max(lease.standbyConsumed(), cmd.standbyConsumed()),
        uncertainLoaned,
        Timestamp.from(newExpiry),
        lease.leaseId());

    jdbc.update(
        "UPDATE gateway_nodes SET last_seen_at = ?, updated_at = ? WHERE gateway_id = ?",
        Timestamp.from(now),
        Timestamp.from(now),
        cmd.gatewayId());

    QuotaLeaseDto updated =
        jdbc.queryForObject(
            LEASE_SELECT_JOIN + " WHERE l.lease_id = ?",
            LeaseManagerService::mapLeaseRow,
            lease.leaseId());
    boolean exhausted =
        (window.availablePool - extraGrant) == 0 && extraGrant < cmd.additionalRequested();
    return recordRenewResult(
        lease.leaseId(),
        idemKey,
        true,
        exhausted,
        false,
        extraGrant,
        updated.allocatedAmount(),
        updated.expiresAt(),
        "",
        updated,
        activePolicy.version());
  }

  private RenewResult recordRenewResult(
      UUID leaseId,
      String idemKey,
      boolean renewed,
      boolean exhausted,
      boolean fenced,
      long grantedExtra,
      long resultingAllocated,
      Instant resultingExpiresAt,
      String reason,
      QuotaLeaseDto lease,
      long currentPolicyVersion) {
    if (idemKey != null) {
      jdbc.update(
          """
          INSERT INTO lease_renew_operations (
              lease_id, idempotency_key, renewed, exhausted, fenced,
              granted_extra, resulting_allocated, resulting_expires_at, rejection_reason, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT (lease_id, idempotency_key) DO NOTHING
          """,
          leaseId,
          idemKey,
          renewed,
          exhausted,
          fenced,
          grantedExtra,
          resultingAllocated,
          resultingExpiresAt != null ? Timestamp.from(resultingExpiresAt) : null,
          reason,
          Timestamp.from(clock.now()));
    }
    return new RenewResult(renewed, exhausted, fenced, lease, 0, reason, currentPolicyVersion);
  }

  @Transactional
  public ReleaseResult releaseLease(ReleaseCommand cmd) {
    List<QuotaLeaseDto> found =
        jdbc.query(
            LEASE_SELECT_JOIN + " WHERE l.lease_id = ? FOR UPDATE OF l",
            LeaseManagerService::mapLeaseRow,
            cmd.leaseId());
    if (found.isEmpty()) {
      return new ReleaseResult(false, 0, 0, "LEASE_NOT_FOUND");
    }
    QuotaLeaseDto lease = found.getFirst();
    if (!lease.gatewayId().equals(cmd.gatewayId())
        || lease.nodeEpoch() != cmd.nodeEpoch()
        || lease.fencingToken() != cmd.fencingToken()) {
      return new ReleaseResult(false, 0, 0, "FENCING_MISMATCH");
    }
    if (lease.status() == LeaseStatus.RELEASED) {
      long totalHeld = lease.allocatedAmount() + lease.standbyAllowance();
      long finalConsumed = lease.lastReportedConsumed();
      long returned = Math.max(0L, totalHeld - finalConsumed - lease.uncertainLoaned());
      return new ReleaseResult(true, returned, finalConsumed, "");
    }
    if (lease.status() != LeaseStatus.ACTIVE) {
      return new ReleaseResult(false, 0, 0, "CANNOT_RELEASE_EXPIRED_OR_FENCED_LEASE");
    }

    long totalHeld = lease.allocatedAmount() + lease.standbyAllowance();
    long settledConsumed = cmd.finalConsumed() + Math.max(0L, cmd.standbyConsumed());
    long uncertainLoaned = Math.max(0L, cmd.uncertainLoaned());
    if (settledConsumed < lease.lastReportedConsumed()
        || cmd.standbyConsumed() < lease.standbyConsumed()
        || settledConsumed + uncertainLoaned > totalHeld) {
      throw new ValidationException(
          "finalConsumed/standby/uncertainLoaned out of bounds for lease " + lease.leaseId());
    }

    Instant now = clock.now();
    long returned = totalHeld - settledConsumed - uncertainLoaned;

    QuotaWindowRow window =
        jdbc.queryForObject(
            "SELECT * FROM quota_windows WHERE id = ? FOR UPDATE",
            LeaseManagerService::mapWindowRow,
            lease.windowId());

    long nextActiveLeased = Math.max(0L, window.activeLeased - totalHeld);
    long nextSettled = window.settledConsumed + settledConsumed;
    long nextUncertain = window.uncertainExpired + uncertainLoaned;
    long committedAfter = nextActiveLeased + nextSettled + nextUncertain;

    // Enforce downward quota reductions upon release instead of returning cancelled headroom back
    // to pool.
    long targetBudget =
        policyLookup
            .findPolicy(lease.policyId())
            .filter(p -> p.enabled() && !p.deleted())
            .map(p -> p.enforcementMode().authorizedBudget(p.quotaLimit()))
            .orElse(window.authorizedBudget);
    long nextAuthorizedBudget = Math.max(targetBudget, committedAfter);
    long nextAvailablePool = Math.max(0L, targetBudget - committedAfter);
    long nextQuotaLimit =
        policyLookup
            .findPolicy(lease.policyId())
            .filter(p -> p.enabled() && !p.deleted())
            .map(PolicyView::quotaLimit)
            .orElse(window.quotaLimit);
    EnforcementMode nextMode =
        policyLookup
            .findPolicy(lease.policyId())
            .filter(p -> p.enabled() && !p.deleted())
            .map(PolicyView::enforcementMode)
            .orElse(window.enforcementMode);

    jdbc.update(
        """
        UPDATE quota_windows
        SET active_leased = ?,
            settled_consumed = ?,
            uncertain_expired = ?,
            quota_limit = ?,
            authorized_budget = ?,
            enforcement_mode = ?,
            available_pool = ?,
            updated_at = ?
        WHERE id = ?
        """,
        nextActiveLeased,
        nextSettled,
        nextUncertain,
        nextQuotaLimit,
        nextAuthorizedBudget,
        nextMode.name(),
        nextAvailablePool,
        Timestamp.from(now),
        lease.windowId());
    long actualPoolIncrease = Math.max(0L, nextAvailablePool - window.availablePool);
    returned = Math.min(returned, actualPoolIncrease);

    String idemKey =
        (cmd.idempotencyKey() != null && !cmd.idempotencyKey().isBlank())
            ? cmd.idempotencyKey().trim()
            : null;
    jdbc.update(
        """
        UPDATE quota_leases
        SET status = 'RELEASED',
            last_reported_consumed = ?,
            standby_consumed = ?,
            uncertain_loaned = ?,
            final_consumed = ?,
            release_idempotency_key = ?,
            closed_at = ?
        WHERE lease_id = ?
        """,
        settledConsumed,
        Math.max(lease.standbyConsumed(), cmd.standbyConsumed()),
        uncertainLoaned,
        settledConsumed,
        idemKey,
        Timestamp.from(now),
        lease.leaseId());

    return new ReleaseResult(true, returned, settledConsumed, "");
  }

  /**
   * Reclaims expired leases conservatively: unconfirmed capacity transitions to uncertain_expired
   * rather than returning to available_pool.
   */
  @Transactional
  public int reclaimExpiredLeases() {
    Instant cutoff = clock.now().minus(DEFAULT_EXPIRY_GRACE);
    Instant now = clock.now();
    List<QuotaLeaseDto> expired =
        jdbc.query(
            LEASE_SELECT_JOIN
                + """
                 WHERE l.status = 'ACTIVE' AND l.expires_at < ?
                 ORDER BY l.window_id, l.lease_id
                 FOR UPDATE OF l SKIP LOCKED
                """,
            LeaseManagerService::mapLeaseRow,
            Timestamp.from(cutoff));

    for (QuotaLeaseDto lease : expired) {
      retireLeaseConservative(lease, LeaseStatus.EXPIRED_UNCERTAIN, now);
      leaseExpiredCounter.increment();
    }
    return expired.size();
  }

  @Transactional(readOnly = true)
  public List<QuotaWindowDto> listQuotaWindows(UUID tenantId) {
    return jdbc.query(
        "SELECT * FROM quota_windows WHERE tenant_id = ? ORDER BY window_start DESC LIMIT 100",
        (rs, rowNum) -> {
          QuotaWindowRow w = mapWindowRow(rs, rowNum);
          return new QuotaWindowDto(
              w.id,
              w.tenantId,
              w.policyId,
              w.windowStart,
              w.windowEnd,
              w.quotaLimit,
              w.authorizedBudget,
              w.enforcementMode,
              w.availablePool,
              w.activeLeased,
              w.settledConsumed,
              w.uncertainExpired);
        },
        tenantId);
  }

  @Transactional(readOnly = true)
  public List<QuotaLeaseDto> listLeases(UUID tenantId) {
    return jdbc.query(
        LEASE_SELECT_JOIN + " WHERE l.tenant_id = ? ORDER BY l.issued_at DESC LIMIT 200",
        LeaseManagerService::mapLeaseRow,
        tenantId);
  }

  @Transactional(readOnly = true)
  public List<GatewayNodeDto> listGatewayNodes() {
    return jdbc.query(
        "SELECT * FROM gateway_nodes ORDER BY last_seen_at DESC",
        (rs, i) ->
            new GatewayNodeDto(
                rs.getString("gateway_id"),
                rs.getLong("current_epoch"),
                rs.getString("advertise_addr"),
                rs.getString("peer_rpc_addr"),
                rs.getString("version"),
                rs.getString("status"),
                rs.getLong("last_applied_policy_seq"),
                rs.getTimestamp("last_seen_at").toInstant()));
  }

  private long fencePriorEpochLeasesLocked(String gatewayId, long newEpoch, Instant now) {
    List<QuotaLeaseDto> priorLeases =
        jdbc.query(
            LEASE_SELECT_JOIN
                + """
                 WHERE l.gateway_id = ? AND l.node_epoch < ? AND l.status = 'ACTIVE'
                 ORDER BY l.window_id, l.lease_id
                 FOR UPDATE OF l
                """,
            LeaseManagerService::mapLeaseRow,
            gatewayId,
            newEpoch);
    for (QuotaLeaseDto lease : priorLeases) {
      retireLeaseConservative(lease, LeaseStatus.FENCED, now);
    }
    return priorLeases.size();
  }

  private void retireLeaseConservative(QuotaLeaseDto lease, LeaseStatus newStatus, Instant now) {
    long totalHeld = lease.allocatedAmount() + lease.standbyAllowance();
    long confirmed = lease.lastReportedConsumed();
    long uncertain = Math.max(0L, totalHeld - confirmed);

    jdbc.queryForObject(
        "SELECT id FROM quota_windows WHERE id = ? FOR UPDATE", UUID.class, lease.windowId());
    jdbc.update(
        """
        UPDATE quota_windows
        SET active_leased = active_leased - ?, settled_consumed = settled_consumed + ?, uncertain_expired = uncertain_expired + ?, updated_at = ?
        WHERE id = ?
        """,
        totalHeld,
        confirmed,
        uncertain,
        Timestamp.from(now),
        lease.windowId());

    jdbc.update(
        "UPDATE quota_leases SET status = ?, closed_at = ? WHERE lease_id = ?",
        newStatus.name(),
        Timestamp.from(now),
        lease.leaseId());
  }

  private QuotaWindowRow findOrCreateNonOverlappingWindowLocked(
      UUID tenantId, PolicyView policy, Instant now) {
    List<QuotaWindowRow> activeOrFuture =
        jdbc.query(
            """
            SELECT * FROM quota_windows
            WHERE tenant_id = ? AND policy_id = ? AND window_end > ?
            ORDER BY window_start ASC
            FOR UPDATE
            """,
            LeaseManagerService::mapWindowRow,
            tenantId,
            policy.policyId(),
            Timestamp.from(now));

    for (QuotaWindowRow w : activeOrFuture) {
      if (!now.isBefore(w.windowStart) && now.isBefore(w.windowEnd)) {
        if (w.quotaLimit != policy.quotaLimit() || w.enforcementMode != policy.enforcementMode()) {
          return syncWindowPolicyLocked(w, policy, now);
        }
        return w;
      }
    }

    long winSec = Math.max(1L, policy.quotaWindowSeconds());
    long winStartSec = (now.getEpochSecond() / winSec) * winSec;
    Instant computedStart = Instant.ofEpochSecond(winStartSec);
    Instant computedEnd = computedStart.plusSeconds(winSec);

    // Clamp against earlier ended windows (e.g. if quotaWindowSeconds increased 60s -> 300s).
    List<QuotaWindowRow> overlappingPrior =
        jdbc.query(
            """
            SELECT * FROM quota_windows
            WHERE tenant_id = ? AND policy_id = ? AND window_end > ?
            ORDER BY window_end DESC
            LIMIT 1
            FOR UPDATE
            """,
            LeaseManagerService::mapWindowRow,
            tenantId,
            policy.policyId(),
            Timestamp.from(computedStart));
    if (!overlappingPrior.isEmpty()) {
      Instant prevEnd = overlappingPrior.getFirst().windowEnd;
      if (prevEnd.isAfter(computedStart) && !prevEnd.isAfter(now)) {
        computedStart = prevEnd;
        computedEnd = computedStart.plusSeconds(winSec);
      }
    }

    // Never extend into a future scheduled window either.
    for (QuotaWindowRow w : activeOrFuture) {
      if (w.windowStart.isAfter(now) && computedEnd.isAfter(w.windowStart)) {
        computedEnd = w.windowStart;
        break;
      }
    }
    if (!computedEnd.isAfter(computedStart)) {
      computedStart = now;
      computedEnd = now.plusSeconds(winSec);
    }

    long authorizedBudget = policy.enforcementMode().authorizedBudget(policy.quotaLimit());
    UUID newWindowId = UUID.randomUUID();
    jdbc.update(
        """
        INSERT INTO quota_windows (id, tenant_id, policy_id, window_start, window_end, quota_limit, authorized_budget, enforcement_mode, available_pool, active_leased, settled_consumed, uncertain_expired, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?)
        ON CONFLICT (tenant_id, policy_id, window_start) DO NOTHING
        """,
        newWindowId,
        tenantId,
        policy.policyId(),
        Timestamp.from(computedStart),
        Timestamp.from(computedEnd),
        policy.quotaLimit(),
        authorizedBudget,
        policy.enforcementMode().name(),
        authorizedBudget,
        Timestamp.from(now));

    return jdbc.queryForObject(
        "SELECT * FROM quota_windows WHERE tenant_id = ? AND policy_id = ? AND window_start = ? FOR UPDATE",
        LeaseManagerService::mapWindowRow,
        tenantId,
        policy.policyId(),
        Timestamp.from(computedStart));
  }

  private QuotaWindowRow syncWindowPolicyLocked(
      QuotaWindowRow window, PolicyView policy, Instant now) {
    long newBudget = policy.enforcementMode().authorizedBudget(policy.quotaLimit());
    long committed = window.activeLeased + window.settledConsumed + window.uncertainExpired;
    long effectiveBudget = Math.max(newBudget, committed);
    long newAvailable = Math.max(0L, newBudget - committed);

    jdbc.update(
        """
        UPDATE quota_windows
        SET quota_limit = ?, authorized_budget = ?, enforcement_mode = ?, available_pool = ?, updated_at = ?
        WHERE id = ?
        """,
        policy.quotaLimit(),
        effectiveBudget,
        policy.enforcementMode().name(),
        newAvailable,
        Timestamp.from(now),
        window.id);

    return jdbc.queryForObject(
        "SELECT * FROM quota_windows WHERE id = ?", LeaseManagerService::mapWindowRow, window.id);
  }

  private static String nonEmpty(String value, String fallback) {
    return (value != null && !value.isBlank()) ? value.trim() : fallback;
  }

  private static final String LEASE_SELECT_JOIN =
      """
      SELECT l.*, w.enforcement_mode AS w_enforcement_mode, w.window_start AS w_window_start, w.window_end AS w_window_end
      FROM quota_leases l
      JOIN quota_windows w ON w.id = l.window_id
      """;

  private static QuotaLeaseDto mapLeaseRow(ResultSet rs, int rowNum) throws SQLException {
    String routeRaw = rs.getString("route_id");
    return new QuotaLeaseDto(
        UUID.fromString(rs.getString("lease_id")),
        UUID.fromString(rs.getString("window_id")),
        UUID.fromString(rs.getString("tenant_id")),
        routeRaw != null ? UUID.fromString(routeRaw) : null,
        UUID.fromString(rs.getString("policy_id")),
        rs.getLong("policy_version"),
        rs.getString("gateway_id"),
        rs.getLong("node_epoch"),
        rs.getLong("fencing_token"),
        rs.getLong("allocated_amount"),
        rs.getLong("standby_allowance"),
        rs.getLong("last_reported_consumed"),
        rs.getLong("standby_consumed"),
        rs.getLong("uncertain_loaned"),
        EnforcementMode.valueOf(rs.getString("w_enforcement_mode")),
        rs.getTimestamp("w_window_start").toInstant(),
        rs.getTimestamp("w_window_end").toInstant(),
        rs.getTimestamp("issued_at").toInstant(),
        rs.getTimestamp("expires_at").toInstant(),
        LeaseStatus.valueOf(rs.getString("status")));
  }

  private record QuotaWindowRow(
      UUID id,
      UUID tenantId,
      UUID policyId,
      Instant windowStart,
      Instant windowEnd,
      long quotaLimit,
      long authorizedBudget,
      EnforcementMode enforcementMode,
      long availablePool,
      long activeLeased,
      long settledConsumed,
      long uncertainExpired) {}

  private static QuotaWindowRow mapWindowRow(ResultSet rs, int rowNum) throws SQLException {
    return new QuotaWindowRow(
        UUID.fromString(rs.getString("id")),
        UUID.fromString(rs.getString("tenant_id")),
        UUID.fromString(rs.getString("policy_id")),
        rs.getTimestamp("window_start").toInstant(),
        rs.getTimestamp("window_end").toInstant(),
        rs.getLong("quota_limit"),
        rs.getLong("authorized_budget"),
        EnforcementMode.valueOf(rs.getString("enforcement_mode")),
        rs.getLong("available_pool"),
        rs.getLong("active_leased"),
        rs.getLong("settled_consumed"),
        rs.getLong("uncertain_expired"));
  }
}
