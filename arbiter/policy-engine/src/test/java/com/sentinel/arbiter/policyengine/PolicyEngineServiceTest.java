package com.sentinel.arbiter.policyengine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sentinel.arbiter.common.exception.ConflictException;
import com.sentinel.arbiter.common.exception.UnsafeUpstreamException;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.port.AuditLogPort;
import com.sentinel.arbiter.common.port.OutboxPublisherPort;
import com.sentinel.arbiter.common.security.UpstreamUrlValidator;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.policyengine.internal.PolicyEntity;
import com.sentinel.arbiter.policyengine.internal.PolicyRepository;
import com.sentinel.arbiter.policyengine.internal.PolicyVersionRepository;
import com.sentinel.arbiter.policyengine.internal.RouteRepository;
import com.sentinel.arbiter.policyengine.internal.TenantRepository;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PolicyEngineServiceTest {

  private final Instant fixedNow = Instant.parse("2026-12-04T12:00:00Z");
  private final TimeProvider clock = () -> fixedNow;

  @Test
  void rejectConcurrentPolicyUpdateWithStaleVersion() {
    PolicyRepository policyRepo = mock(PolicyRepository.class);
    PolicyVersionRepository versionRepo = mock(PolicyVersionRepository.class);
    TenantRepository tenantRepo = mock(TenantRepository.class);
    RouteRepository routeRepo = mock(RouteRepository.class);
    OutboxPublisherPort outbox = mock(OutboxPublisherPort.class);
    AuditLogPort audit = mock(AuditLogPort.class);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    PolicyService service =
        new PolicyService(
            policyRepo, versionRepo, tenantRepo, routeRepo, outbox, audit, clock, mapper);

    UUID tenantId = UUID.randomUUID();
    UUID policyId = UUID.randomUUID();
    PolicyEntity existing =
        new PolicyEntity(
            policyId,
            tenantId,
            null,
            "default-strict",
            50,
            100,
            1000,
            60,
            EnforcementMode.STRICT,
            1,
            10,
            true,
            fixedNow,
            fixedNow);
    when(policyRepo.findById(policyId)).thenReturn(Optional.of(existing));

    assertThrows(
        ConflictException.class,
        () ->
            service.updatePolicy(
                tenantId,
                policyId,
                new PolicyService.UpdatePolicyCommand(
                    null,
                    "default-strict",
                    75,
                    120,
                    1500,
                    60,
                    EnforcementMode.STRICT,
                    1,
                    10,
                    true,
                    fixedNow,
                    99L),
                "admin-1",
                "trace-1",
                "req-1"));
  }

  @Test
  void rejectAmbiguousActivePolicyPrecedence() {
    PolicyRepository policyRepo = mock(PolicyRepository.class);
    PolicyVersionRepository versionRepo = mock(PolicyVersionRepository.class);
    TenantRepository tenantRepo = mock(TenantRepository.class);
    RouteRepository routeRepo = mock(RouteRepository.class);
    OutboxPublisherPort outbox = mock(OutboxPublisherPort.class);
    AuditLogPort audit = mock(AuditLogPort.class);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    PolicyService service =
        new PolicyService(
            policyRepo, versionRepo, tenantRepo, routeRepo, outbox, audit, clock, mapper);

    UUID tenantId = UUID.randomUUID();
    when(tenantRepo.existsById(tenantId)).thenReturn(true);
    when(policyRepo
            .existsByTenantIdAndRouteIdIsNullAndPriorityAndEnabledTrueAndDeletedFalseAndIdNot(
                any(), any(Integer.class), any()))
        .thenReturn(true);

    assertThrows(
        ConflictException.class,
        () ->
            service.createPolicy(
                new PolicyService.CreatePolicyCommand(
                    tenantId,
                    null,
                    "ambiguous-policy",
                    10,
                    20,
                    500,
                    60,
                    EnforcementMode.STRICT,
                    1,
                    10,
                    true,
                    fixedNow),
                "admin-1",
                "trace-1",
                "req-1"));
  }

  @Test
  void routeCreationBlocksSsrfMetadataTarget() {
    RouteRepository routeRepo = mock(RouteRepository.class);
    PolicyRepository policyRepo = mock(PolicyRepository.class);
    TenantRepository tenantRepo = mock(TenantRepository.class);
    OutboxPublisherPort outbox = mock(OutboxPublisherPort.class);
    AuditLogPort audit = mock(AuditLogPort.class);
    UpstreamUrlValidator validator = new UpstreamUrlValidator(Set.of("upstream"), false);

    RouteService service =
        new RouteService(routeRepo, policyRepo, tenantRepo, validator, outbox, audit, clock);

    UUID tenantId = UUID.randomUUID();
    when(tenantRepo.existsById(tenantId)).thenReturn(true);

    assertThrows(
        UnsafeUpstreamException.class,
        () ->
            service.createRoute(
                new RouteService.CreateRouteCommand(
                    tenantId,
                    "ssrf-attempt",
                    "GET",
                    "/api/v1/meta",
                    "http://169.254.169.254/latest/meta-data",
                    10,
                    true),
                "admin-1",
                "trace-1",
                "req-1"));
  }

  @Test
  void createPolicyPersistsVersionAndEnqueuesOutbox() {
    PolicyRepository policyRepo = mock(PolicyRepository.class);
    PolicyVersionRepository versionRepo = mock(PolicyVersionRepository.class);
    TenantRepository tenantRepo = mock(TenantRepository.class);
    RouteRepository routeRepo = mock(RouteRepository.class);
    OutboxPublisherPort outbox = mock(OutboxPublisherPort.class);
    AuditLogPort audit = mock(AuditLogPort.class);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    PolicyService service =
        new PolicyService(
            policyRepo, versionRepo, tenantRepo, routeRepo, outbox, audit, clock, mapper);

    UUID tenantId = UUID.randomUUID();
    when(tenantRepo.existsById(tenantId)).thenReturn(true);
    when(policyRepo.saveAndFlush(any())).thenAnswer(inv -> inv.getArgument(0));

    PolicyDto created =
        service.createPolicy(
            new PolicyService.CreatePolicyCommand(
                tenantId,
                null,
                "orders-strict",
                100,
                200,
                5000,
                60,
                EnforcementMode.STRICT,
                1,
                10,
                true,
                fixedNow),
            "admin-1",
            "trace-1",
            "req-1");

    assertEquals("orders-strict", created.name());
    verify(versionRepo).save(any());
    verify(outbox).enqueue(any(), any(), any(), any(), any());
    verify(audit).record(any());
  }
}
