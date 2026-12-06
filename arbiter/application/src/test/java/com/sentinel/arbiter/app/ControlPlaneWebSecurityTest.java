package com.sentinel.arbiter.app;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.app.web.GlobalExceptionHandler;
import com.sentinel.arbiter.app.web.PolicyController;
import com.sentinel.arbiter.app.web.RouteController;
import com.sentinel.arbiter.app.web.TenantController;
import com.sentinel.arbiter.app.web.TraceCorrelationFilter;
import com.sentinel.arbiter.common.exception.AccessDeniedDomainException;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.TenantStatus;
import com.sentinel.arbiter.policyengine.PolicyDto;
import com.sentinel.arbiter.policyengine.PolicyService;
import com.sentinel.arbiter.policyengine.RouteDto;
import com.sentinel.arbiter.policyengine.RouteService;
import com.sentinel.arbiter.policyengine.TenantDto;
import com.sentinel.arbiter.policyengine.TenantService;
import com.sentinel.arbiter.rbacabac.RbacAbacService;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class ControlPlaneWebSecurityTest {

  @Test
  void tenantRouteAndPolicyControllersValidateAndEnforceRbac() throws Exception {
    TenantService tenantService = mock(TenantService.class);
    RouteService routeService = mock(RouteService.class);
    PolicyService policyService = mock(PolicyService.class);
    RbacAbacService rbac = mock(RbacAbacService.class);
    PrincipalContextResolver resolver = new PrincipalContextResolver();

    MockMvc mvc =
        MockMvcBuilders.standaloneSetup(
                new TenantController(tenantService, rbac, resolver),
                new RouteController(routeService, rbac, resolver),
                new PolicyController(policyService, rbac, resolver))
            .addFilters(new TraceCorrelationFilter())
            .setControllerAdvice(new GlobalExceptionHandler())
            .build();

    UUID tenantId = UUID.randomUUID();
    UUID routeId = UUID.randomUUID();
    UUID policyId = UUID.randomUUID();
    Instant now = Instant.parse("2026-12-05T10:00:00Z");

    var adminAuth =
        new UsernamePasswordAuthenticationToken(
            "sentinel-admin", "n/a", List.of(new SimpleGrantedAuthority("ROLE_PLATFORM_ADMIN")));

    doNothing().when(rbac).authorize(any(), any(), any());
    when(tenantService.createTenant(eq("acme"), eq("sentinel-admin"), any(), any()))
        .thenReturn(new TenantDto(tenantId, "acme", TenantStatus.ACTIVE, 0L, now, now));
    when(routeService.createRoute(any(), eq("sentinel-admin"), any(), any()))
        .thenReturn(
            new RouteDto(
                routeId,
                tenantId,
                "orders",
                "GET",
                "/api/v1/orders/*",
                "http://upstream:8085",
                10,
                true,
                0L,
                now,
                now));
    when(policyService.createPolicy(any(), eq("sentinel-admin"), any(), any()))
        .thenReturn(
            new PolicyDto(
                policyId,
                tenantId,
                routeId,
                "strict-3",
                10.0,
                10L,
                3L,
                60L,
                EnforcementMode.STRICT,
                1L,
                10,
                true,
                false,
                0L,
                now,
                now,
                now));

    mvc.perform(
            post("/api/v1/tenants")
                .principal(adminAuth)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"name\":\"acme\"}"))
        .andExpect(status().isCreated())
        .andExpect(jsonPath("$.id").value(tenantId.toString()))
        .andExpect(jsonPath("$.status").value("ACTIVE"));

    mvc.perform(
            post("/api/v1/tenants/{tenantId}/routes", tenantId)
                .principal(adminAuth)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    "{\"name\":\"orders\",\"method\":\"GET\",\"pathPattern\":\"/api/v1/orders/*\",\"upstreamUrl\":\"http://upstream:8085\"}"))
        .andExpect(status().isCreated())
        .andExpect(jsonPath("$.id").value(routeId.toString()));

    mvc.perform(
            post("/api/v1/tenants/{tenantId}/policies", tenantId)
                .principal(adminAuth)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    "{\"routeId\":\""
                        + routeId
                        + "\",\"name\":\"strict-3\",\"requestsPerSecond\":10,\"burstCapacity\":10,\"quotaLimit\":3,\"quotaWindowSeconds\":60,\"enforcementMode\":\"STRICT\"}"))
        .andExpect(status().isCreated())
        .andExpect(jsonPath("$.quotaLimit").value(3));

    // Reject invalid blank payload via Jakarta Validation
    mvc.perform(
            post("/api/v1/tenants")
                .principal(adminAuth)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"name\":\"\"}"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.errorCode").value("VALIDATION_ERROR"));

    // Enforce RBAC denial mapping to 403
    doThrow(new AccessDeniedDomainException("Cross-tenant access denied"))
        .when(rbac)
        .authorize(any(), eq(tenantId), eq("policy:read"));
    mvc.perform(get("/api/v1/tenants/{tenantId}/policies", tenantId).principal(adminAuth))
        .andExpect(status().isForbidden())
        .andExpect(jsonPath("$.errorCode").value("ACCESS_DENIED"));
  }
}
