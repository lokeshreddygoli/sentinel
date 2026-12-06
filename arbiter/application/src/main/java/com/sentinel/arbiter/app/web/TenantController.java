package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.common.model.TenantStatus;
import com.sentinel.arbiter.policyengine.TenantDto;
import com.sentinel.arbiter.policyengine.TenantService;
import com.sentinel.arbiter.rbacabac.RbacAbacService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tenants")
public class TenantController {

  private final TenantService tenantService;
  private final RbacAbacService rbacAbac;
  private final PrincipalContextResolver principalResolver;

  public TenantController(
      TenantService tenantService,
      RbacAbacService rbacAbac,
      PrincipalContextResolver principalResolver) {
    this.tenantService = tenantService;
    this.rbacAbac = rbacAbac;
    this.principalResolver = principalResolver;
  }

  public record CreateTenantRequest(@NotBlank @Size(max = 120) String name) {}

  public record UpdateTenantRequest(@NotBlank @Size(max = 120) String name, long expectedVersion) {}

  @PostMapping
  @ResponseStatus(HttpStatus.CREATED)
  public TenantDto create(
      @Valid @RequestBody CreateTenantRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "tenant:create");
    return tenantService.createTenant(
        req.name(),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }

  @GetMapping
  public List<TenantDto> list(
      @RequestParam(defaultValue = "0") int page,
      @RequestParam(defaultValue = "50") int size,
      Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    if (principal != null
        && principal.tokenTenantId() != null
        && !principal.tokenRoles().contains("PLATFORM_ADMIN")) {
      rbacAbac.authorize(principal, principal.tokenTenantId(), "tenant:read");
      return List.of(tenantService.getTenant(principal.tokenTenantId()));
    }
    rbacAbac.authorize(principal, null, "tenant:read");
    return tenantService.listTenants(page, size);
  }

  @GetMapping("/{tenantId}")
  public TenantDto get(@PathVariable UUID tenantId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "tenant:read");
    return tenantService.getTenant(tenantId);
  }

  @PatchMapping("/{tenantId}")
  public TenantDto update(
      @PathVariable UUID tenantId,
      @Valid @RequestBody UpdateTenantRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "tenant:write");
    return tenantService.updateTenant(
        tenantId,
        req.name(),
        req.expectedVersion(),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }

  @PostMapping("/{tenantId}/activate")
  public TenantDto activate(
      @PathVariable UUID tenantId, Authentication auth, HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "tenant:write");
    return tenantService.setStatus(
        tenantId,
        TenantStatus.ACTIVE,
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }

  @PostMapping("/{tenantId}/suspend")
  public TenantDto suspend(
      @PathVariable UUID tenantId, Authentication auth, HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "tenant:write");
    return tenantService.setStatus(
        tenantId,
        TenantStatus.SUSPENDED,
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }
}
