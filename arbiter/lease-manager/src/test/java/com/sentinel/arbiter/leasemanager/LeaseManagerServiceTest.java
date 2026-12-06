package com.sentinel.arbiter.leasemanager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sentinel.arbiter.common.exception.ValidationException;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.LeaseStatus;
import com.sentinel.arbiter.common.model.TenantStatus;
import com.sentinel.arbiter.common.port.ForecastSizingPort;
import com.sentinel.arbiter.common.port.PolicyLookupPort;
import com.sentinel.arbiter.common.port.PolicyLookupPort.PolicyView;
import com.sentinel.arbiter.common.time.TimeProvider;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

class LeaseManagerServiceTest {

  @Test
  void enforcementModeAuthorizedBudgetsFollowInvariants() {
    assertEquals(1000L, EnforcementMode.STRICT.authorizedBudget(1000L));
    assertEquals(1050L, EnforcementMode.BOUNDED_5.authorizedBudget(1000L));
    assertEquals(1200L, EnforcementMode.BOUNDED_20.authorizedBudget(1000L));
    assertEquals(10L, EnforcementMode.BOUNDED_5.authorizedBudget(10L));
    assertEquals(12L, EnforcementMode.BOUNDED_20.authorizedBudget(10L));
  }

  @Test
  void suspendedTenantIsRejectedBeforeTouchingQuotaPool() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    PolicyLookupPort policyLookup = mock(PolicyLookupPort.class);
    ForecastSizingPort forecast = mock(ForecastSizingPort.class);
    TimeProvider clock = () -> Instant.parse("2026-12-04T12:00:00Z");

    UUID tenantId = UUID.randomUUID();
    when(policyLookup.findTenantStatus(tenantId)).thenReturn(Optional.of(TenantStatus.SUSPENDED));

    LeaseManagerService service =
        new LeaseManagerService(jdbc, policyLookup, forecast, clock, new SimpleMeterRegistry());

    var res =
        service.acquireLease(
            new LeaseManagerService.AcquireCommand(
                "gw-1", 1, tenantId, null, UUID.randomUUID(), 1, 50, "idem-1"));

    assertFalse(res.granted());
    assertEquals("TENANT_SUSPENDED", res.rejectionReason());
  }

  @Test
  void staleNodeEpochRegistrationThrowsValidationError() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    PolicyLookupPort policyLookup = mock(PolicyLookupPort.class);
    ForecastSizingPort forecast = mock(ForecastSizingPort.class);
    TimeProvider clock = () -> Instant.parse("2026-12-04T12:00:00Z");

    when(jdbc.queryForObject(anyString(), org.mockito.ArgumentMatchers.eq(Long.class), anyString()))
        .thenReturn(10L);

    LeaseManagerService service =
        new LeaseManagerService(jdbc, policyLookup, forecast, clock, new SimpleMeterRegistry());

    assertThrows(
        ValidationException.class,
        () -> service.registerGateway("gw-1", 5L, "gw-1:8080", "gw-1:9091", "1.0.0"));
  }

  @Test
  void defect4AcquireRejectsMismatchedPolicyVersion() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    PolicyLookupPort policyLookup = mock(PolicyLookupPort.class);
    ForecastSizingPort forecast = mock(ForecastSizingPort.class);
    Instant now = Instant.parse("2026-12-05T12:00:00Z");

    UUID tenantId = UUID.randomUUID();
    UUID policyId = UUID.randomUUID();
    when(policyLookup.findTenantStatus(tenantId)).thenReturn(Optional.of(TenantStatus.ACTIVE));
    when(policyLookup.findPolicy(policyId))
        .thenReturn(
            Optional.of(
                new PolicyView(
                    policyId,
                    tenantId,
                    null,
                    "p1",
                    10.0,
                    10L,
                    100L,
                    60L,
                    EnforcementMode.STRICT,
                    1L,
                    10,
                    true,
                    false,
                    3L,
                    now)));

    LeaseManagerService service =
        new LeaseManagerService(jdbc, policyLookup, forecast, () -> now, new SimpleMeterRegistry());

    var res =
        service.acquireLease(
            new LeaseManagerService.AcquireCommand(
                "gw-1", 1, tenantId, null, policyId, 2L, 10, "idem-v2"));
    assertFalse(res.granted());
    assertEquals("POLICY_VERSION_MISMATCH", res.rejectionReason());
    assertEquals(3L, res.currentPolicyVersion());
  }

  @Test
  @SuppressWarnings("unchecked")
  void defect4RenewFencesLeaseWhenPolicyVersionChanged() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    PolicyLookupPort policyLookup = mock(PolicyLookupPort.class);
    ForecastSizingPort forecast = mock(ForecastSizingPort.class);
    Instant now = Instant.parse("2026-12-05T12:00:00Z");

    UUID leaseId = UUID.randomUUID();
    UUID windowId = UUID.randomUUID();
    UUID tenantId = UUID.randomUUID();
    UUID policyId = UUID.randomUUID();
    QuotaLeaseDto existingLease =
        new QuotaLeaseDto(
            leaseId,
            windowId,
            tenantId,
            null,
            policyId,
            1L,
            "gw-1",
            1L,
            10L,
            50L,
            5L,
            0L,
            0L,
            0L,
            EnforcementMode.BOUNDED_5,
            now,
            now.plusSeconds(60),
            now,
            now.plusSeconds(30),
            LeaseStatus.ACTIVE);

    when(jdbc.query(anyString(), any(RowMapper.class), org.mockito.ArgumentMatchers.eq(leaseId)))
        .thenReturn(List.of(existingLease));
    when(jdbc.query(
            anyString(),
            any(RowMapper.class),
            org.mockito.ArgumentMatchers.eq(leaseId),
            org.mockito.ArgumentMatchers.eq("renew-1")))
        .thenReturn(List.of());
    when(policyLookup.findTenantStatus(tenantId)).thenReturn(Optional.of(TenantStatus.ACTIVE));
    when(policyLookup.findPolicy(policyId))
        .thenReturn(
            Optional.of(
                new PolicyView(
                    policyId,
                    tenantId,
                    null,
                    "p1",
                    10.0,
                    10L,
                    50L,
                    60L,
                    EnforcementMode.STRICT,
                    1L,
                    10,
                    true,
                    false,
                    2L,
                    now)));

    LeaseManagerService service =
        new LeaseManagerService(jdbc, policyLookup, forecast, () -> now, new SimpleMeterRegistry());

    var res =
        service.renewLease(
            new LeaseManagerService.RenewCommand(
                leaseId, "gw-1", 1L, 10L, 10L, 0L, 0L, 20L, "renew-1"));
    assertFalse(res.renewed());
    assertEquals("POLICY_VERSION_CHANGED", res.rejectionReason());
    assertEquals(2L, res.currentPolicyVersion());
  }

  @Test
  void acquireRejectsPolicyBeforeEffectiveFromBoundary() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    PolicyLookupPort policyLookup = mock(PolicyLookupPort.class);
    ForecastSizingPort forecast = mock(ForecastSizingPort.class);
    Instant now = Instant.parse("2026-12-05T12:00:00Z");
    Instant effectiveFuture = now.plusSeconds(120);

    UUID tenantId = UUID.randomUUID();
    UUID policyId = UUID.randomUUID();
    when(policyLookup.findTenantStatus(tenantId)).thenReturn(Optional.of(TenantStatus.ACTIVE));
    when(policyLookup.findPolicy(policyId))
        .thenReturn(
            Optional.of(
                new PolicyView(
                    policyId,
                    tenantId,
                    null,
                    "future-pol",
                    10.0,
                    10L,
                    100L,
                    60L,
                    EnforcementMode.STRICT,
                    1L,
                    10,
                    true,
                    false,
                    1L,
                    effectiveFuture)));

    LeaseManagerService service =
        new LeaseManagerService(jdbc, policyLookup, forecast, () -> now, new SimpleMeterRegistry());

    var res =
        service.acquireLease(
            new LeaseManagerService.AcquireCommand(
                "gw-1", 1, tenantId, null, policyId, 1L, 10, "idem-future"));
    assertFalse(res.granted());
    assertEquals("POLICY_NOT_YET_EFFECTIVE", res.rejectionReason());
    assertEquals(1L, res.currentPolicyVersion());
  }

  @Test
  @SuppressWarnings("unchecked")
  void acquireReusesActiveLongerWindowWhenDurationShrinksPreventingOverlap() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    PolicyLookupPort policyLookup = mock(PolicyLookupPort.class);
    ForecastSizingPort forecast = mock(ForecastSizingPort.class);
    Instant winStart = Instant.parse("2026-12-05T12:00:00Z");
    Instant now = Instant.parse("2026-12-05T12:02:15Z");
    Instant winEnd = winStart.plusSeconds(300);

    UUID tenantId = UUID.randomUUID();
    UUID policyId = UUID.randomUUID();
    UUID winId = UUID.randomUUID();
    UUID routeId = UUID.randomUUID();
    UUID leaseId = UUID.randomUUID();

    when(policyLookup.findTenantStatus(tenantId)).thenReturn(Optional.of(TenantStatus.ACTIVE));
    when(policyLookup.findPolicy(policyId))
        .thenReturn(
            Optional.of(
                new PolicyView(
                    policyId,
                    tenantId,
                    routeId,
                    "shrunk-window-pol",
                    50.0,
                    20L,
                    100L,
                    60L, // changed from 300s down to 60s mid-window!
                    EnforcementMode.STRICT,
                    1L,
                    10,
                    true,
                    false,
                    2L,
                    winStart)));

    when(jdbc.query(
            org.mockito.ArgumentMatchers.contains("SELECT current_epoch"),
            any(org.springframework.jdbc.core.ResultSetExtractor.class),
            org.mockito.ArgumentMatchers.eq("gw-1")))
        .thenReturn(1L);
    when(jdbc.queryForObject(
            org.mockito.ArgumentMatchers.contains("SELECT id FROM rate_limit_policies"),
            org.mockito.ArgumentMatchers.eq(UUID.class),
            org.mockito.ArgumentMatchers.eq(policyId)))
        .thenReturn(policyId);
    when(jdbc.query(
            org.mockito.ArgumentMatchers.contains("WHERE l.gateway_id = ? AND l.node_epoch = ?"),
            any(RowMapper.class),
            org.mockito.ArgumentMatchers.eq("gw-1"),
            org.mockito.ArgumentMatchers.eq(1L),
            org.mockito.ArgumentMatchers.eq("idem-win-overlap")))
        .thenReturn(List.of());

    QuotaWindowDto active300s =
        new QuotaWindowDto(
            winId,
            tenantId,
            policyId,
            winStart,
            winEnd,
            100L,
            100L,
            EnforcementMode.STRICT,
            80L,
            20L,
            0L,
            0L);

    // Return active [12:00, 12:05) window on activeOrFuture query -> must reuse without inserting
    // overlapping [12:02, 12:03)!
    when(jdbc.query(
            org.mockito.ArgumentMatchers.contains("FROM quota_windows"),
            any(RowMapper.class),
            org.mockito.ArgumentMatchers.eq(tenantId),
            org.mockito.ArgumentMatchers.eq(policyId),
            any()))
        .thenAnswer(
            inv -> {
              var rs = mock(java.sql.ResultSet.class);
              when(rs.getString("id")).thenReturn(winId.toString());
              when(rs.getString("tenant_id")).thenReturn(tenantId.toString());
              when(rs.getString("policy_id")).thenReturn(policyId.toString());
              when(rs.getTimestamp("window_start")).thenReturn(java.sql.Timestamp.from(winStart));
              when(rs.getTimestamp("window_end")).thenReturn(java.sql.Timestamp.from(winEnd));
              when(rs.getLong("quota_limit")).thenReturn(100L);
              when(rs.getLong("authorized_budget")).thenReturn(100L);
              when(rs.getString("enforcement_mode")).thenReturn("STRICT");
              when(rs.getLong("available_pool")).thenReturn(80L);
              when(rs.getLong("active_leased")).thenReturn(20L);
              when(rs.getLong("settled_consumed")).thenReturn(0L);
              when(rs.getLong("uncertain_expired")).thenReturn(0L);
              RowMapper<?> rm = inv.getArgument(1, RowMapper.class);
              return List.of(rm.mapRow(rs, 0));
            });

    when(jdbc.queryForObject(
            org.mockito.ArgumentMatchers.contains("FROM gateway_nodes WHERE status = 'ACTIVE'"),
            org.mockito.ArgumentMatchers.eq(Integer.class),
            any()))
        .thenReturn(1);
    when(forecast.recommendLeaseSize(
            any(),
            any(),
            org.mockito.ArgumentMatchers.eq(10L),
            org.mockito.ArgumentMatchers.eq(80L),
            org.mockito.ArgumentMatchers.eq(100L),
            org.mockito.ArgumentMatchers.eq(1),
            any()))
        .thenReturn(new ForecastSizingPort.ForecastRecommendation(10L, 10.0, 0.8, "TEST"));
    when(jdbc.queryForObject(
            org.mockito.ArgumentMatchers.contains("WHERE l.lease_id = ?"),
            any(RowMapper.class),
            any(UUID.class)))
        .thenReturn(
            new QuotaLeaseDto(
                leaseId,
                winId,
                tenantId,
                routeId,
                policyId,
                2L,
                "gw-1",
                1L,
                1L,
                10L,
                0L,
                0L,
                0L,
                0L,
                EnforcementMode.STRICT,
                winStart,
                winEnd,
                now,
                now.plusSeconds(30),
                LeaseStatus.ACTIVE));

    LeaseManagerService service =
        new LeaseManagerService(jdbc, policyLookup, forecast, () -> now, new SimpleMeterRegistry());
    var res =
        service.acquireLease(
            new LeaseManagerService.AcquireCommand(
                "gw-1", 1L, tenantId, routeId, policyId, 2L, 10L, "idem-win-overlap"));
    assertFalse(res.exhausted());
    assertEquals(true, res.granted());
    assertEquals(winStart, res.lease().windowStart());
    assertEquals(winEnd, res.lease().windowEnd());
    // Ensure INSERT INTO quota_windows was NEVER invoked!
    org.mockito.Mockito.verify(jdbc, org.mockito.Mockito.never())
        .update(
            org.mockito.ArgumentMatchers.contains("INSERT INTO quota_windows"),
            any(Object[].class));
    _unused(active300s);
  }

  private static void _unused(Object ignored) {}
}
