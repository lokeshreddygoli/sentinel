package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.policyengine.PolicyDto;
import com.sentinel.arbiter.policyengine.PolicyService;
import com.sentinel.arbiter.policyengine.PolicyService.CreatePolicyCommand;
import com.sentinel.arbiter.policyengine.PolicyService.UpdatePolicyCommand;
import com.sentinel.arbiter.policyengine.PolicyVersionDto;
import com.sentinel.arbiter.rbacabac.RbacAbacService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** REST endpoints for tenant-scoped rate-limit policy CRUD and version history. */
@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/policies")
public class PolicyController {

  private final PolicyService policyService;
  private final RbacAbacService rbacAbac;
  private final PrincipalContextResolver principalResolver;

  public PolicyController(
      PolicyService policyService,
      RbacAbacService rbacAbac,
      PrincipalContextResolver principalResolver) {
    this.policyService = policyService;
    this.rbacAbac = rbacAbac;
    this.principalResolver = principalResolver;
  }

  public record CreatePolicyRequest(
      UUID routeId,
      @NotBlank @Size(max = 160) String name,
      @Positive double requestsPerSecond,
      @Positive long burstCapacity,
      @Min(0) long quotaLimit,
      @Min(1) long quotaWindowSeconds,
      @NotNull EnforcementMode enforcementMode,
      Long requestCost,
      Integer priority,
      Boolean enabled,
      Instant effectiveFrom) {}

  public record UpdatePolicyRequest(
      UUID routeId,
      @NotBlank @Size(max = 160) String name,
      @Positive double requestsPerSecond,
      @Positive long burstCapacity,
      @Min(0) long quotaLimit,
      @Min(1) long quotaWindowSeconds,
      @NotNull EnforcementMode enforcementMode,
      Long requestCost,
      Integer priority,
      Boolean enabled,
      Instant effectiveFrom,
      long expectedVersion) {}

  @PostMapping
  @ResponseStatus(HttpStatus.CREATED)
  public PolicyDto create(
      @PathVariable UUID tenantId,
      @Valid @RequestBody CreatePolicyRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal =
        principalResolver.resolve(auth, Map.of("quota_limit", String.valueOf(req.quotaLimit())));
    rbacAbac.authorize(principal, tenantId, "policy:write");
    return policyService.createPolicy(
        new CreatePolicyCommand(
            tenantId,
            req.routeId(),
            req.name(),
            req.requestsPerSecond(),
            req.burstCapacity(),
            req.quotaLimit(),
            req.quotaWindowSeconds(),
            req.enforcementMode(),
            req.requestCost() != null ? req.requestCost() : 1L,
            req.priority() != null ? req.priority() : 100,
            req.enabled() == null || req.enabled(),
            req.effectiveFrom()),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }

  @GetMapping
  public List<PolicyDto> list(@PathVariable UUID tenantId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "policy:read");
    return policyService.listPoliciesByTenant(tenantId);
  }

  @GetMapping("/{policyId}")
  public PolicyDto get(
      @PathVariable UUID tenantId, @PathVariable UUID policyId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "policy:read");
    return policyService.getPolicy(tenantId, policyId);
  }

  @GetMapping("/{policyId}/versions")
  public List<PolicyVersionDto> versions(
      @PathVariable UUID tenantId, @PathVariable UUID policyId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "policy:read");
    return policyService.listPolicyVersions(tenantId, policyId);
  }

  @PutMapping("/{policyId}")
  public PolicyDto update(
      @PathVariable UUID tenantId,
      @PathVariable UUID policyId,
      @Valid @RequestBody UpdatePolicyRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal =
        principalResolver.resolve(auth, Map.of("quota_limit", String.valueOf(req.quotaLimit())));
    rbacAbac.authorize(principal, tenantId, "policy:write");
    return policyService.updatePolicy(
        tenantId,
        policyId,
        new UpdatePolicyCommand(
            req.routeId(),
            req.name(),
            req.requestsPerSecond(),
            req.burstCapacity(),
            req.quotaLimit(),
            req.quotaWindowSeconds(),
            req.enforcementMode(),
            req.requestCost() != null ? req.requestCost() : 1L,
            req.priority() != null ? req.priority() : 100,
            req.enabled() == null || req.enabled(),
            req.effectiveFrom(),
            req.expectedVersion()),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }

  @DeleteMapping("/{policyId}")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  public void delete(
      @PathVariable UUID tenantId,
      @PathVariable UUID policyId,
      @RequestParam long expectedVersion,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "policy:write");
    policyService.deletePolicy(
        tenantId,
        policyId,
        expectedVersion,
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }
}
