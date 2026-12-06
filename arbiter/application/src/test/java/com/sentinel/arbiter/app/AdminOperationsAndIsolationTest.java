package com.sentinel.arbiter.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.arbiter.app.audit.DataRetentionService;
import com.sentinel.arbiter.app.audit.PostgresAuditService;
import com.sentinel.arbiter.app.audit.PostgresAuditService.AuditLogView;
import com.sentinel.arbiter.app.config.SentinelProperties;
import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.app.web.AdminOperationsController;
import com.sentinel.arbiter.app.web.GlobalExceptionHandler;
import com.sentinel.arbiter.app.web.TenantObservabilityController;
import com.sentinel.arbiter.app.web.TraceCorrelationFilter;
import com.sentinel.arbiter.common.exception.AccessDeniedDomainException;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.LeaseStatus;
import com.sentinel.arbiter.common.port.UsageAggregateQueryPort;
import com.sentinel.arbiter.common.port.UsageAggregateQueryPort.UsageBucket;
import com.sentinel.arbiter.forecastservice.StatisticalForecastService;
import com.sentinel.arbiter.leasemanager.GatewayNodeDto;
import com.sentinel.arbiter.leasemanager.LeaseManagerService;
import com.sentinel.arbiter.leasemanager.QuotaLeaseDto;
import com.sentinel.arbiter.leasemanager.QuotaWindowDto;
import com.sentinel.arbiter.leasemanager.UsageIngestionService;
import com.sentinel.arbiter.leasemanager.UsageIngestionService.FailedEventDto;
import com.sentinel.arbiter.leasemanager.UsageIngestionService.UsageAnalyticsRow;
import com.sentinel.arbiter.rbacabac.JwtSigningKeyService;
import com.sentinel.arbiter.rbacabac.RbacAbacService;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * Verifies admin operational endpoints (quarantine replay, retention archive + gzip export, JWK
 * rotation, RBAC/ABAC assignment, forecasting), tenant usage/audit search, and strict cross-tenant
 * isolation using the real {@link RbacAbacService}, {@link DataRetentionService}, and {@link
 * StatisticalForecastService}.
 */
class AdminOperationsAndIsolationTest {

  @TempDir Path archiveDir;

  @SuppressWarnings("unchecked")
  @Test
  void operationalEndpointsExportGzipForecastAndEnforceCrossTenantIsolation() throws Exception {
    UUID tenantA = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    UUID tenantB = UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
    UUID policyId = UUID.fromString("cccccccc-cccc-cccc-cccc-cccccccccccc");
    UUID routeId = UUID.fromString("eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee");
    UUID failedId = UUID.fromString("dddddddd-dddd-dddd-dddd-dddddddddddd");
    Instant now = Instant.parse("2026-12-05T12:00:00Z");

    // Mock JDBC backing real RbacAbacService + real DataRetentionService
    JdbcTemplate rbacJdbc = mock(JdbcTemplate.class);
    when(rbacJdbc.queryForObject(
            eq("SELECT COUNT(*) FROM roles WHERE name = ?"), eq(Integer.class), anyString()))
        .thenAnswer(
            inv -> {
              String role = inv.getArgument(2, String.class);
              return "TENANT_ADMIN".equals(role) || "PLATFORM_ADMIN".equals(role) ? 1 : 0;
            });
    when(rbacJdbc.queryForObject(
            contains("tenant_role_assignments"), eq(Integer.class), anyString()))
        .thenReturn(0);
    when(rbacJdbc.queryForObject(
            contains("role_permissions"), eq(Integer.class), eq("TENANT_ADMIN"), anyString()))
        .thenReturn(1);
    when(rbacJdbc.query(anyString(), any(RowMapper.class), any(), any())).thenReturn(List.of());

    RbacAbacService realRbac = new RbacAbacService(rbacJdbc);

    JdbcTemplate retentionJdbc = mock(JdbcTemplate.class);
    doAnswer(
            inv -> {
              RowCallbackHandler rch = inv.getArgument(1, RowCallbackHandler.class);
              ResultSet rs = mock(ResultSet.class);
              when(rs.getString("event_id")).thenReturn("evt-001");
              when(rs.getString("gateway_id")).thenReturn("gw-1");
              when(rs.getLong("node_epoch")).thenReturn(1L);
              when(rs.getLong("sequence_no")).thenReturn(7L);
              when(rs.getString("tenant_id")).thenReturn(tenantA.toString());
              when(rs.getString("route_id")).thenReturn(routeId.toString());
              when(rs.getString("policy_id")).thenReturn(policyId.toString());
              when(rs.getString("lease_id")).thenReturn(UUID.randomUUID().toString());
              when(rs.getLong("cost")).thenReturn(1L);
              when(rs.getBoolean("allowed")).thenReturn(true);
              when(rs.getInt("status_code")).thenReturn(200);
              when(rs.getBoolean("critical")).thenReturn(false);
              when(rs.getLong("latency_micros")).thenReturn(420L);
              when(rs.getString("trace_id")).thenReturn("trace-abc");
              when(rs.getString("request_id")).thenReturn("req-123");
              when(rs.getTimestamp("occurred_at")).thenReturn(Timestamp.from(now));
              rch.processRow(rs);
              return null;
            })
        .when(retentionJdbc)
        .query(anyString(), any(RowCallbackHandler.class), any(), any(), any(), any());
    when(retentionJdbc.update(anyString(), any(Timestamp.class))).thenReturn(1);

    SentinelProperties props =
        new SentinelProperties(
            new SentinelProperties.GrpcProperties(9090, false, "", null),
            new SentinelProperties.SecurityProperties(
                "https://arbiter.sentinel.local", 10, "sentinel-admin", "hash", List.of(), false),
            new SentinelProperties.RetentionProperties(30, archiveDir.toString()));
    DataRetentionService realRetention =
        new DataRetentionService(retentionJdbc, new ObjectMapper(), () -> now, props);

    UsageAggregateQueryPort aggPort =
        (tid, pid, bucketSec, since, until) ->
            List.of(
                new UsageBucket(now.minusSeconds(300), 60, 10L, 0L, 10L),
                new UsageBucket(now.minusSeconds(240), 60, 15L, 0L, 15L),
                new UsageBucket(now.minusSeconds(180), 60, 20L, 1L, 20L),
                new UsageBucket(now.minusSeconds(120), 60, 25L, 2L, 25L));
    StatisticalForecastService realForecast = new StatisticalForecastService(aggPort);

    UsageIngestionService usageIngestion = mock(UsageIngestionService.class);
    when(usageIngestion.listFailedEvents("QUARANTINED", 0, 50))
        .thenReturn(
            List.of(
                new FailedEventDto(
                    failedId,
                    "USAGE_INGEST",
                    "gw-1",
                    "evt-quar-1",
                    "{}",
                    "MALFORMED_COST",
                    0,
                    "QUARANTINED",
                    now,
                    now)));
    when(usageIngestion.replayFailedEvent(failedId)).thenReturn(true);
    when(usageIngestion.queryUsageAnalytics(eq(tenantA), any(), any(), eq(60), eq(0), eq(100)))
        .thenReturn(
            List.of(
                new UsageAnalyticsRow(
                    tenantA, "GET /api/v1/orders/*", policyId, now, 60, 42L, 3L, 42L, 380L)));

    JwtSigningKeyService keyService = mock(JwtSigningKeyService.class);
    when(keyService.rotateKey()).thenReturn("kid-rotated-2026");

    LeaseManagerService leaseManager = mock(LeaseManagerService.class);
    when(leaseManager.listGatewayNodes())
        .thenReturn(
            List.of(
                new GatewayNodeDto(
                    "gw-1",
                    1L,
                    "tollgate-1:8081",
                    "tollgate-1:9092",
                    "0.2.0",
                    "HEALTHY",
                    10L,
                    now)));
    when(leaseManager.listLeases(tenantA))
        .thenReturn(
            List.of(
                new QuotaLeaseDto(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    tenantA,
                    routeId,
                    policyId,
                    1L,
                    "gw-1",
                    1L,
                    1L,
                    50L,
                    10L,
                    5L,
                    0L,
                    0L,
                    EnforcementMode.BOUNDED_5,
                    now,
                    now.plusSeconds(60),
                    now,
                    now.plusSeconds(30),
                    LeaseStatus.ACTIVE)));
    when(leaseManager.listQuotaWindows(tenantA))
        .thenReturn(
            List.of(
                new QuotaWindowDto(
                    UUID.randomUUID(),
                    tenantA,
                    policyId,
                    now,
                    now.plusSeconds(60),
                    100L,
                    105L,
                    EnforcementMode.BOUNDED_5,
                    50L,
                    10L,
                    0L,
                    45L)));

    PostgresAuditService auditService = mock(PostgresAuditService.class);
    when(auditService.search(eq(tenantA), any(), any(), any(), any(), eq(0), eq(50)))
        .thenReturn(
            List.of(
                new AuditLogView(
                    UUID.randomUUID(),
                    tenantA,
                    "sentinel-admin",
                    "ADMIN_USER",
                    "POLICY_CREATED",
                    "POLICY",
                    policyId.toString(),
                    "SUCCESS",
                    "trace-1",
                    "req-1",
                    "{}",
                    now)));

    PrincipalContextResolver resolver = new PrincipalContextResolver();
    MockMvc mvc =
        MockMvcBuilders.standaloneSetup(
                new AdminOperationsController(
                    usageIngestion,
                    realRetention,
                    keyService,
                    realRbac,
                    leaseManager,
                    realForecast,
                    resolver,
                    () -> now),
                new TenantObservabilityController(
                    leaseManager, usageIngestion, auditService, realRbac, resolver, () -> now))
            .addFilters(new TraceCorrelationFilter())
            .setControllerAdvice(new GlobalExceptionHandler())
            .build();

    var platformAdmin =
        new UsernamePasswordAuthenticationToken(
            "sentinel-admin", "n/a", List.of(new SimpleGrantedAuthority("ROLE_PLATFORM_ADMIN")));

    Jwt tenantAJwt =
        Jwt.withTokenValue("tok-tenant-a")
            .header("alg", "RS256")
            .subject("admin-a")
            .claim("client_id", "client-a")
            .claim("tenant_id", tenantA.toString())
            .claim("roles", List.of("TENANT_ADMIN"))
            .build();
    var tenantAAuth =
        new JwtAuthenticationToken(
            tenantAJwt, List.of(new SimpleGrantedAuthority("ROLE_TENANT_ADMIN")), "client-a");

    // 1. Admin operational APIs succeed as PLATFORM_ADMIN
    mvc.perform(get("/api/v1/admin/failed-events").principal(platformAdmin))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].eventKey").value("evt-quar-1"));

    mvc.perform(post("/api/v1/admin/failed-events/{id}/replay", failedId).principal(platformAdmin))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.replayed").value(true));

    MvcResult archiveRes =
        mvc.perform(
                post("/api/v1/admin/retention/archive-export")
                    .principal(platformAdmin)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content("{\"purge\":true}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.exportedUsageRows").value(1))
            .andExpect(jsonPath("$.purgedUsageRows").value(1))
            .andReturn();
    String exportedPath =
        new ObjectMapper()
            .readTree(archiveRes.getResponse().getContentAsString())
            .get("exportFilePath")
            .asText();
    assertTrue(Files.exists(Path.of(exportedPath)));

    MvcResult exportRes =
        mvc.perform(
                get("/api/v1/admin/exports/usage")
                    .param("tenantId", tenantA.toString())
                    .principal(tenantAAuth))
            .andExpect(status().isOk())
            .andExpect(header().string("Content-Type", "application/gzip"))
            .andReturn();
    try (GZIPInputStream gis =
        new GZIPInputStream(
            new ByteArrayInputStream(exportRes.getResponse().getContentAsByteArray()))) {
      String jsonl = new String(gis.readAllBytes(), StandardCharsets.UTF_8);
      assertTrue(jsonl.contains("\"eventId\":\"evt-001\""));
      assertTrue(jsonl.contains(tenantA.toString()));
    }

    mvc.perform(post("/api/v1/admin/keys/rotate").principal(platformAdmin))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.activeKeyId").value("kid-rotated-2026"));

    mvc.perform(
            post("/api/v1/admin/rbac/roles")
                .principal(platformAdmin)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    "{\"principalId\":\"ops-1\",\"tenantId\":\""
                        + tenantA
                        + "\",\"roleName\":\"TENANT_ADMIN\"}"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("ASSIGNED"));

    mvc.perform(
            post("/api/v1/admin/rbac/attributes")
                .principal(platformAdmin)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    "{\"principalId\":\"ops-1\",\"tenantId\":\""
                        + tenantA
                        + "\",\"key\":\"max_quota_ceiling\",\"value\":\"10000\"}"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("SET"));
    verify(rbacJdbc)
        .update(
            anyString(),
            any(),
            eq("ops-1"),
            eq(tenantA),
            eq("max_quota_ceiling"),
            eq("10000"),
            any());

    mvc.perform(get("/api/v1/admin/gateways").principal(platformAdmin))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].gatewayId").value("gw-1"));

    // 2. Tenant A can read its own forecast, usage, audit-logs, leases, and quota-windows
    mvc.perform(
            get("/api/v1/tenants/{tid}/forecast", tenantA)
                .param("policyId", policyId.toString())
                .principal(tenantAAuth))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.sampleBuckets").value(4))
        .andExpect(jsonPath("$.method").value("HYBRID_SMA_SES_TREND"));

    mvc.perform(get("/api/v1/tenants/{tid}/usage", tenantA).principal(tenantAAuth))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].allowedCount").value(42));

    mvc.perform(get("/api/v1/tenants/{tid}/audit-logs", tenantA).principal(tenantAAuth))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].action").value("POLICY_CREATED"));

    mvc.perform(get("/api/v1/tenants/{tid}/leases", tenantA).principal(tenantAAuth))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].gatewayId").value("gw-1"));

    mvc.perform(get("/api/v1/tenants/{tid}/quota-windows", tenantA).principal(tenantAAuth))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].authorizedBudget").value(105));

    // 3. Strict cross-tenant isolation: tenant A token is DENIED (403) on tenant B & global admin
    // routes
    mvc.perform(get("/api/v1/tenants/{tid}/usage", tenantB).principal(tenantAAuth))
        .andExpect(status().isForbidden())
        .andExpect(jsonPath("$.errorCode").value("ACCESS_DENIED"));

    mvc.perform(get("/api/v1/tenants/{tid}/audit-logs", tenantB).principal(tenantAAuth))
        .andExpect(status().isForbidden())
        .andExpect(jsonPath("$.errorCode").value("ACCESS_DENIED"));

    mvc.perform(get("/api/v1/tenants/{tid}/forecast", tenantB).principal(tenantAAuth))
        .andExpect(status().isForbidden());

    mvc.perform(
            get("/api/v1/admin/exports/usage")
                .param("tenantId", tenantB.toString())
                .principal(tenantAAuth))
        .andExpect(status().isForbidden());

    mvc.perform(get("/api/v1/admin/failed-events").principal(tenantAAuth))
        .andExpect(status().isForbidden());

    // Direct ABAC enforcement check: attribute max_quota_ceiling=500 blocks quota_limit=999
    doAnswer(
            inv -> {
              RowCallbackHandler rch = inv.getArgument(1, RowCallbackHandler.class);
              ResultSet rs = mock(ResultSet.class);
              when(rs.getString("attribute_key")).thenReturn("max_quota_ceiling");
              when(rs.getString("attribute_value")).thenReturn("500");
              rch.processRow(rs);
              return null;
            })
        .when(rbacJdbc)
        .query(anyString(), any(RowCallbackHandler.class), eq("client-a"), eq(tenantA));
    assertThrows(
        AccessDeniedDomainException.class,
        () ->
            realRbac.authorize(
                new RbacAbacService.PrincipalContext(
                    "client-a", Set.of("TENANT_ADMIN"), tenantA, Map.of("quota_limit", "999")),
                tenantA,
                "policy:write"));

    // Verify StatisticalForecastService matches expectation & stays within availablePool
    var rep = realForecast.forecastDemand(tenantA, policyId, now);
    assertEquals(4, rep.sampleBuckets());
    assertTrue(rep.predictedRequestsPerMin() > 0.0);
    var rec = realForecast.recommendLeaseSize(tenantA, policyId, 10L, 12L, 100L, 3, now);
    assertTrue(rec.recommendedAmount() >= 1L && rec.recommendedAmount() <= 12L);
  }
}
