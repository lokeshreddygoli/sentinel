package com.sentinel.arbiter.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sentinel.arbiter.app.grpc.GatewayAuthServerInterceptor;
import com.sentinel.proto.v1.AcquireLeaseRequest;
import com.sentinel.proto.v1.GetPolicySnapshotRequest;
import com.sentinel.proto.v1.LeaseServiceGrpc;
import com.sentinel.proto.v1.PolicyDistributionServiceGrpc;
import com.sentinel.proto.v1.RegisterGatewayRequest;
import com.sentinel.proto.v1.ReleaseLeaseRequest;
import com.sentinel.proto.v1.RenewLeaseRequest;
import com.sentinel.proto.v1.ReportUsageBatchRequest;
import com.sentinel.proto.v1.UsageEvent;
import com.sentinel.proto.v1.UsageIngestionServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Tag("integration")
@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class VerticalSlicePostgresIntegrationTest {

  @Container
  static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>(
              DockerImageName.parse(
                      "postgres:16-alpine@sha256:f2f98726820d0342055351c6e9d36e705f5bfffb3dd53ff556325114b08afb6d")
                  .asCompatibleSubstituteFor("postgres"))
          .withDatabaseName("sentinel")
          .withUsername("sentinel")
          .withPassword("sentinel-test");

  @DynamicPropertySource
  static void configureProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("sentinel.grpc.port", () -> "19090");
    registry.add("sentinel.grpc.tls.enabled", () -> "false");
    registry.add("sentinel.grpc.allow-insecure-dev-auth", () -> "true");
    registry.add("sentinel.grpc.shared-secret", () -> "sentinel-test-gateway-secret");
  }

  @Autowired private TestRestTemplate rest;

  @Test
  @SuppressWarnings("unchecked")
  void fullControlPlaneFlowWithPostgresMigrationsAuthConcurrentRenewReleaseAndUsageDedup()
      throws Exception {
    HttpHeaders adminHeaders = new HttpHeaders();
    adminHeaders.setBasicAuth("sentinel-admin", "test-only-admin-secret");
    adminHeaders.setContentType(MediaType.APPLICATION_JSON);

    // 1. Create tenant
    ResponseEntity<Map> tenantResp =
        rest.postForEntity(
            "/api/v1/tenants",
            new HttpEntity<>(Map.of("name", "acme-slice"), adminHeaders),
            Map.class);
    assertEquals(HttpStatus.CREATED, tenantResp.getStatusCode());
    String tenantId = (String) tenantResp.getBody().get("id");
    assertNotNull(tenantId);

    // 2. Create route
    ResponseEntity<Map> routeResp =
        rest.postForEntity(
            "/api/v1/tenants/" + tenantId + "/routes",
            new HttpEntity<>(
                Map.of(
                    "name", "orders-get",
                    "method", "GET",
                    "pathPattern", "/api/v1/orders/*",
                    "upstreamUrl", "http://localhost:8085",
                    "priority", 10,
                    "enabled", true),
                adminHeaders),
            Map.class);
    assertEquals(HttpStatus.CREATED, routeResp.getStatusCode());
    String routeId = (String) routeResp.getBody().get("id");

    // 3. Create strict policy with quotaLimit = 3 (and test bounded mode later)
    ResponseEntity<Map> policyResp =
        rest.postForEntity(
            "/api/v1/tenants/" + tenantId + "/policies",
            new HttpEntity<>(
                Map.of(
                    "routeId",
                    routeId,
                    "name",
                    "strict-3",
                    "requestsPerSecond",
                    50.0,
                    "burstCapacity",
                    10,
                    "quotaLimit",
                    3,
                    "quotaWindowSeconds",
                    60,
                    "enforcementMode",
                    "STRICT",
                    "requestCost",
                    1,
                    "priority",
                    10,
                    "enabled",
                    true),
                adminHeaders),
            Map.class);
    assertEquals(HttpStatus.CREATED, policyResp.getStatusCode());
    String policyId = (String) policyResp.getBody().get("id");

    // 4. Create OAuth2 client & exchange client credentials for JWT
    ResponseEntity<Map> clientResp =
        rest.postForEntity(
            "/api/v1/tenants/" + tenantId + "/clients",
            new HttpEntity<>(
                Map.of("clientName", "acme-client", "scopes", "api:read"), adminHeaders),
            Map.class);
    assertEquals(HttpStatus.CREATED, clientResp.getStatusCode());
    Map<String, Object> clientObj = (Map<String, Object>) clientResp.getBody().get("client");
    String clientId = (String) clientObj.get("clientId");
    String clientSecret = (String) clientResp.getBody().get("plainClientSecret");

    HttpHeaders tokenHeaders = new HttpHeaders();
    tokenHeaders.setBasicAuth(clientId, clientSecret);
    tokenHeaders.setContentType(MediaType.APPLICATION_FORM_URLENCODED);
    MultiValueMap<String, String> form = new LinkedMultiValueMap<>();
    form.add("grant_type", "client_credentials");
    form.add("scope", "api:read");
    ResponseEntity<Map> tokenResp =
        rest.postForEntity("/oauth2/token", new HttpEntity<>(form, tokenHeaders), Map.class);
    assertEquals(HttpStatus.OK, tokenResp.getStatusCode());
    assertNotNull(tokenResp.getBody().get("access_token"));

    ResponseEntity<Map> jwksResp = rest.getForEntity("/oauth2/jwks", Map.class);
    assertEquals(HttpStatus.OK, jwksResp.getStatusCode());
    assertFalse(((List<?>) jwksResp.getBody().get("keys")).isEmpty());

    // 5. Connect authenticated gRPC client
    Metadata gwMeta = new Metadata();
    gwMeta.put(GatewayAuthServerInterceptor.GATEWAY_ID_HEADER, "gw-test-1");
    gwMeta.put(GatewayAuthServerInterceptor.GATEWAY_SECRET_HEADER, "sentinel-test-gateway-secret");

    ManagedChannel channel =
        ManagedChannelBuilder.forAddress("127.0.0.1", 19090)
            .usePlaintext()
            .intercept(MetadataUtils.newAttachHeadersInterceptor(gwMeta))
            .build();
    try {
      var policyStub = PolicyDistributionServiceGrpc.newBlockingStub(channel);
      var leaseStub = LeaseServiceGrpc.newBlockingStub(channel);
      var usageStub = UsageIngestionServiceGrpc.newBlockingStub(channel);

      var reg =
          leaseStub.registerGateway(
              RegisterGatewayRequest.newBuilder()
                  .setGatewayId("gw-test-1")
                  .setNodeEpoch(1L)
                  .setAdvertiseAddr("127.0.0.1:8081")
                  .build());
      assertTrue(reg.getRegistered());

      var snap =
          policyStub.getPolicySnapshot(
              GetPolicySnapshotRequest.newBuilder()
                  .setGatewayId("gw-test-1")
                  .setNodeEpoch(1L)
                  .build());
      assertTrue(
          snap.getSnapshot().getPoliciesList().stream()
              .anyMatch(p -> p.getPolicyId().equals(policyId)));

      // Acquire chunk of 1 out of 3
      var acq1 =
          leaseStub.acquireLease(
              AcquireLeaseRequest.newBuilder()
                  .setGatewayId("gw-test-1")
                  .setNodeEpoch(1L)
                  .setTenantId(tenantId)
                  .setRouteId(routeId)
                  .setPolicyId(policyId)
                  .setPolicyVersion(0L)
                  .setRequestedAmount(1L)
                  .setIdempotencyKey("acq-1")
                  .build());
      assertTrue(acq1.getGranted());
      assertEquals(1L, acq1.getLease().getAllocatedAmount());

      // Defect 5 regression: concurrent RenewLease with SAME idempotency_key must allocate extra=1
      // ONLY ONCE!
      try (var pool = Executors.newFixedThreadPool(2)) {
        Callable<com.sentinel.proto.v1.RenewLeaseResponse> renewTask =
            () ->
                leaseStub.renewLease(
                    RenewLeaseRequest.newBuilder()
                        .setLeaseId(acq1.getLease().getLeaseId())
                        .setGatewayId("gw-test-1")
                        .setNodeEpoch(1L)
                        .setFencingToken(acq1.getLease().getFencingToken())
                        .setConsumedSoFar(1L)
                        .setRegularConsumed(1L)
                        .setAdditionalRequested(1L)
                        .setIdempotencyKey("renew-concurrent-idem")
                        .build());
        Future<com.sentinel.proto.v1.RenewLeaseResponse> f1 = pool.submit(renewTask);
        Future<com.sentinel.proto.v1.RenewLeaseResponse> f2 = pool.submit(renewTask);
        var r1 = f1.get(5, TimeUnit.SECONDS);
        var r2 = f2.get(5, TimeUnit.SECONDS);
        assertTrue(r1.getRenewed() && r2.getRenewed());
        assertEquals(2L, r1.getLease().getAllocatedAmount());
        assertEquals(2L, r2.getLease().getAllocatedAmount());
      }

      // Release lease with 1 consumed + 0 standby + 0 uncertain -> returns 1 to available_pool
      // (leaving 2 remaining)
      var rel =
          leaseStub.releaseLease(
              ReleaseLeaseRequest.newBuilder()
                  .setLeaseId(acq1.getLease().getLeaseId())
                  .setGatewayId("gw-test-1")
                  .setNodeEpoch(1L)
                  .setFencingToken(acq1.getLease().getFencingToken())
                  .setFinalConsumed(1L)
                  .setRegularConsumed(1L)
                  .setIdempotencyKey("rel-1")
                  .build());
      assertTrue(rel.getReleased());
      assertEquals(1L, rel.getReturnedAmount());

      // Report usage batch and duplicate replay -> explicit event ID acks & idempotent dedup
      var batch =
          ReportUsageBatchRequest.newBuilder()
              .setGatewayId("gw-test-1")
              .setNodeEpoch(1L)
              .addEvents(
                  UsageEvent.newBuilder()
                      .setEventId("gw-test-1:1:1")
                      .setGatewayId("gw-test-1")
                      .setNodeEpoch(1L)
                      .setSequenceNo(1L)
                      .setTenantId(tenantId)
                      .setRouteId(routeId)
                      .setPolicyId(policyId)
                      .setLeaseId(acq1.getLease().getLeaseId())
                      .setCost(1L)
                      .setAllowed(true)
                      .setStatusCode(200)
                      .setCritical(true)
                      .setOccurredAt(
                          com.sentinel.arbiter.common.time.TimeProvider.toProto(Instant.now()))
                      .build())
              .build();
      var ing1 = usageStub.reportUsageBatch(batch);
      assertEquals(1, ing1.getAcceptedCount());
      assertEquals(List.of("gw-test-1:1:1"), ing1.getAckedEventIdsList());
      var ing2 = usageStub.reportUsageBatch(batch);
      assertEquals(0, ing2.getAcceptedCount());
      assertEquals(1, ing2.getDeduplicatedCount());
      assertEquals(List.of("gw-test-1:1:1"), ing2.getAckedEventIdsList());

      ResponseEntity<List> usageResp =
          rest.exchange(
              "/api/v1/tenants/" + tenantId + "/usage",
              HttpMethod.GET,
              new HttpEntity<>(adminHeaders),
              List.class);
      assertEquals(HttpStatus.OK, usageResp.getStatusCode());
      assertFalse(usageResp.getBody().isEmpty());

      // Same-window restart recovery: register at epoch=2, acquire new chunk of 1 out of 2
      // remaining,
      // then verify prior-epoch lease fencing & budget conservation.
      var acqBeforeRestart =
          leaseStub.acquireLease(
              AcquireLeaseRequest.newBuilder()
                  .setGatewayId("gw-test-1")
                  .setNodeEpoch(1L)
                  .setTenantId(tenantId)
                  .setRouteId(routeId)
                  .setPolicyId(policyId)
                  .setPolicyVersion(0L)
                  .setRequestedAmount(1L)
                  .setIdempotencyKey("acq-before-restart")
                  .build());
      assertTrue(acqBeforeRestart.getGranted());

      var regEpoch2 =
          leaseStub.registerGateway(
              RegisterGatewayRequest.newBuilder()
                  .setGatewayId("gw-test-1")
                  .setNodeEpoch(2L)
                  .setAdvertiseAddr("127.0.0.1:8081")
                  .build());
      assertEquals(1L, regEpoch2.getFencedPriorLeases());

      // Remaining pool is strictly 1 (3 total - 1 settled - 1 uncertain_expired from epoch 1 crash)
      var acqEpoch2 =
          leaseStub.acquireLease(
              AcquireLeaseRequest.newBuilder()
                  .setGatewayId("gw-test-1")
                  .setNodeEpoch(2L)
                  .setTenantId(tenantId)
                  .setRouteId(routeId)
                  .setPolicyId(policyId)
                  .setPolicyVersion(0L)
                  .setRequestedAmount(2L)
                  .setIdempotencyKey("acq-epoch2")
                  .build());
      assertTrue(acqEpoch2.getGranted());
      assertEquals(1L, acqEpoch2.getLease().getAllocatedAmount());
    } finally {
      channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void nonOverlappingWindowsQuotaReductionIsolationAuditReplayRetentionAndForecasting()
      throws Exception {
    HttpHeaders adminHeaders = new HttpHeaders();
    adminHeaders.setBasicAuth("sentinel-admin", "test-only-admin-secret");
    adminHeaders.setContentType(MediaType.APPLICATION_JSON);

    // Create two tenants A and B to verify PostgreSQL-backed isolation
    ResponseEntity<Map> tAResp =
        rest.postForEntity(
            "/api/v1/tenants", new HttpEntity<>(Map.of("name", "iso-a"), adminHeaders), Map.class);
    ResponseEntity<Map> tBResp =
        rest.postForEntity(
            "/api/v1/tenants", new HttpEntity<>(Map.of("name", "iso-b"), adminHeaders), Map.class);
    String tenantA = (String) tAResp.getBody().get("id");
    String tenantB = (String) tBResp.getBody().get("id");

    ResponseEntity<Map> routeA =
        rest.postForEntity(
            "/api/v1/tenants/" + tenantA + "/routes",
            new HttpEntity<>(
                Map.of(
                    "name", "r-win",
                    "method", "GET",
                    "pathPattern", "/api/v1/win/*",
                    "upstreamUrl", "http://localhost:8085",
                    "priority", 10,
                    "enabled", true),
                adminHeaders),
            Map.class);
    String routeId = (String) routeA.getBody().get("id");

    // Start with 300s window & BOUNDED_20 quota=100 (budget=120)
    ResponseEntity<Map> polA =
        rest.postForEntity(
            "/api/v1/tenants/" + tenantA + "/policies",
            new HttpEntity<>(
                Map.of(
                    "routeId",
                    routeId,
                    "name",
                    "win-pol",
                    "requestsPerSecond",
                    100.0,
                    "burstCapacity",
                    50,
                    "quotaLimit",
                    100,
                    "quotaWindowSeconds",
                    300,
                    "enforcementMode",
                    "BOUNDED_20",
                    "requestCost",
                    1,
                    "priority",
                    10,
                    "enabled",
                    true),
                adminHeaders),
            Map.class);
    String policyId = (String) polA.getBody().get("id");
    long polVer = ((Number) polA.getBody().get("version")).longValue();

    // Connect gRPC, acquire v1 lease in 300s BOUNDED_20 window BEFORE shrinking duration to 60s
    // STRICT
    Metadata gwMeta = new Metadata();
    gwMeta.put(GatewayAuthServerInterceptor.GATEWAY_ID_HEADER, "gw-win-1");
    gwMeta.put(GatewayAuthServerInterceptor.GATEWAY_SECRET_HEADER, "sentinel-test-gateway-secret");
    ManagedChannel channel =
        ManagedChannelBuilder.forAddress("127.0.0.1", 19090)
            .usePlaintext()
            .intercept(MetadataUtils.newAttachHeadersInterceptor(gwMeta))
            .build();
    try {
      var leaseStub = LeaseServiceGrpc.newBlockingStub(channel);
      leaseStub.registerGateway(
          RegisterGatewayRequest.newBuilder().setGatewayId("gw-win-1").setNodeEpoch(1L).build());
      var acqBeforeBump =
          leaseStub.acquireLease(
              AcquireLeaseRequest.newBuilder()
                  .setGatewayId("gw-win-1")
                  .setNodeEpoch(1L)
                  .setTenantId(tenantA)
                  .setRouteId(routeId)
                  .setPolicyId(policyId)
                  .setPolicyVersion(polVer)
                  .setRequestedAmount(12L)
                  .setIdempotencyKey("acq-win-v1")
                  .build());
      assertTrue(acqBeforeBump.getGranted());

      // Update policy mid-window to 60s window & STRICT quota=30
      ResponseEntity<Map> polUpd =
          rest.exchange(
              "/api/v1/tenants/" + tenantA + "/policies/" + policyId,
              HttpMethod.PUT,
              new HttpEntity<>(
                  Map.ofEntries(
                      Map.entry("routeId", routeId),
                      Map.entry("name", "win-pol"),
                      Map.entry("requestsPerSecond", 100.0),
                      Map.entry("burstCapacity", 50),
                      Map.entry("quotaLimit", 30),
                      Map.entry("quotaWindowSeconds", 60),
                      Map.entry("enforcementMode", "STRICT"),
                      Map.entry("requestCost", 1),
                      Map.entry("priority", 10),
                      Map.entry("enabled", true),
                      Map.entry("expectedVersion", polVer)),
                  adminHeaders),
              Map.class);
      assertEquals(HttpStatus.OK, polUpd.getStatusCode());
      long newVer = ((Number) polUpd.getBody().get("version")).longValue();

      // Acquire concurrent allocations in transitioned window & settle standby/loaned release
      // accounting
      var relV1 =
          leaseStub.releaseLease(
              ReleaseLeaseRequest.newBuilder()
                  .setLeaseId(acqBeforeBump.getLease().getLeaseId())
                  .setGatewayId("gw-win-1")
                  .setNodeEpoch(1L)
                  .setFencingToken(acqBeforeBump.getLease().getFencingToken())
                  .setFinalConsumed(5L)
                  .setRegularConsumed(5L)
                  .setStandbyConsumed(2L)
                  .setUncertainLoaned(1L)
                  .setIdempotencyKey("rel-win-v1")
                  .build());
      assertTrue(relV1.getReleased());

      try (var pool = Executors.newFixedThreadPool(2)) {
        Future<com.sentinel.proto.v1.AcquireLeaseResponse> c1 =
            pool.submit(
                () ->
                    leaseStub.acquireLease(
                        AcquireLeaseRequest.newBuilder()
                            .setGatewayId("gw-win-1")
                            .setNodeEpoch(1L)
                            .setTenantId(tenantA)
                            .setRouteId(routeId)
                            .setPolicyId(policyId)
                            .setPolicyVersion(newVer)
                            .setRequestedAmount(10L)
                            .setIdempotencyKey("acq-win-after-dur-1")
                            .build()));
        Future<com.sentinel.proto.v1.AcquireLeaseResponse> c2 =
            pool.submit(
                () ->
                    leaseStub.acquireLease(
                        AcquireLeaseRequest.newBuilder()
                            .setGatewayId("gw-win-1")
                            .setNodeEpoch(1L)
                            .setTenantId(tenantA)
                            .setRouteId(routeId)
                            .setPolicyId(policyId)
                            .setPolicyVersion(newVer)
                            .setRequestedAmount(10L)
                            .setIdempotencyKey("acq-win-after-dur-2")
                            .build()));
        assertTrue(c1.get(5, TimeUnit.SECONDS).getGranted());
        assertTrue(c2.get(5, TimeUnit.SECONDS).getGranted());
      }

      // Verify audit logs persisted in PostgreSQL
      ResponseEntity<List> auditResp =
          rest.exchange(
              "/api/v1/tenants/" + tenantA + "/audit-logs",
              HttpMethod.GET,
              new HttpEntity<>(adminHeaders),
              List.class);
      assertEquals(HttpStatus.OK, auditResp.getStatusCode());
      assertTrue(auditResp.getBody().size() >= 2);

      ResponseEntity<List> winResp =
          rest.exchange(
              "/api/v1/tenants/" + tenantA + "/quota-windows",
              HttpMethod.GET,
              new HttpEntity<>(adminHeaders),
              List.class);
      assertEquals(HttpStatus.OK, winResp.getStatusCode());
      assertEquals(1, winResp.getBody().size());
    } finally {
      channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    // Verify forecast, retention export, and failed-events admin endpoints against real Postgres
    ResponseEntity<Map> forecastResp =
        rest.exchange(
            "/api/v1/tenants/" + tenantA + "/forecast?policyId=" + policyId,
            HttpMethod.GET,
            new HttpEntity<>(adminHeaders),
            Map.class);
    assertEquals(HttpStatus.OK, forecastResp.getStatusCode());

    ResponseEntity<List> failedResp =
        rest.exchange(
            "/api/v1/admin/failed-events",
            HttpMethod.GET,
            new HttpEntity<>(adminHeaders),
            List.class);
    assertEquals(HttpStatus.OK, failedResp.getStatusCode());

    ResponseEntity<byte[]> exportResp =
        rest.exchange(
            "/api/v1/admin/exports/usage?tenantId=" + tenantA,
            HttpMethod.GET,
            new HttpEntity<>(adminHeaders),
            byte[].class);
    assertEquals(HttpStatus.OK, exportResp.getStatusCode());

    // Confirm tenantB client is rejected on tenantA resources
    ResponseEntity<Map> cB =
        rest.postForEntity(
            "/api/v1/tenants/" + tenantB + "/clients",
            new HttpEntity<>(Map.of("clientName", "client-b", "scopes", "api:read"), adminHeaders),
            Map.class);
    Map<String, Object> cObj = (Map<String, Object>) cB.getBody().get("client");
    HttpHeaders tokHeaders = new HttpHeaders();
    tokHeaders.setBasicAuth(
        (String) cObj.get("clientId"), (String) cB.getBody().get("plainClientSecret"));
    tokHeaders.setContentType(MediaType.APPLICATION_FORM_URLENCODED);
    MultiValueMap<String, String> f = new LinkedMultiValueMap<>();
    f.add("grant_type", "client_credentials");
    f.add("scope", "api:read");
    String tokB =
        (String)
            rest.postForEntity("/oauth2/token", new HttpEntity<>(f, tokHeaders), Map.class)
                .getBody()
                .get("access_token");
    HttpHeaders bearerB = new HttpHeaders();
    bearerB.setBearerAuth(tokB);
    ResponseEntity<Map> crossAccess =
        rest.exchange(
            "/api/v1/tenants/" + tenantA + "/audit-logs",
            HttpMethod.GET,
            new HttpEntity<>(bearerB),
            Map.class);
    assertEquals(HttpStatus.FORBIDDEN, crossAccess.getStatusCode());
  }
}
