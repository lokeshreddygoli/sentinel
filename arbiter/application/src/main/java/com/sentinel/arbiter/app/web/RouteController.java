package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.policyengine.RouteDto;
import com.sentinel.arbiter.policyengine.RouteService;
import com.sentinel.arbiter.policyengine.RouteService.CreateRouteCommand;
import com.sentinel.arbiter.policyengine.RouteService.UpdateRouteCommand;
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
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** REST endpoints for tenant-scoped API route management. */
@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/routes")
public class RouteController {

  private final RouteService routeService;
  private final RbacAbacService rbacAbac;
  private final PrincipalContextResolver principalResolver;

  public RouteController(
      RouteService routeService,
      RbacAbacService rbacAbac,
      PrincipalContextResolver principalResolver) {
    this.routeService = routeService;
    this.rbacAbac = rbacAbac;
    this.principalResolver = principalResolver;
  }

  public record CreateRouteRequest(
      @NotBlank @Size(max = 120) String name,
      String method,
      @NotBlank @Size(max = 500) String pathPattern,
      @NotBlank @Size(max = 1000) String upstreamUrl,
      Integer priority,
      Boolean enabled) {}

  public record UpdateRouteRequest(
      @NotBlank @Size(max = 120) String name,
      String method,
      @NotBlank @Size(max = 500) String pathPattern,
      @NotBlank @Size(max = 1000) String upstreamUrl,
      Integer priority,
      Boolean enabled,
      long expectedVersion) {}

  @PostMapping
  @ResponseStatus(HttpStatus.CREATED)
  public RouteDto create(
      @PathVariable UUID tenantId,
      @Valid @RequestBody CreateRouteRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "route:write");
    return routeService.createRoute(
        new CreateRouteCommand(
            tenantId,
            req.name(),
            req.method(),
            req.pathPattern(),
            req.upstreamUrl(),
            req.priority() != null ? req.priority() : 100,
            req.enabled() == null || req.enabled()),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }

  @GetMapping
  public List<RouteDto> list(@PathVariable UUID tenantId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "route:read");
    return routeService.listRoutesByTenant(tenantId);
  }

  @GetMapping("/{routeId}")
  public RouteDto get(
      @PathVariable UUID tenantId, @PathVariable UUID routeId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "route:read");
    return routeService.getRoute(tenantId, routeId);
  }

  @PutMapping("/{routeId}")
  public RouteDto update(
      @PathVariable UUID tenantId,
      @PathVariable UUID routeId,
      @Valid @RequestBody UpdateRouteRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "route:write");
    return routeService.updateRoute(
        tenantId,
        routeId,
        new UpdateRouteCommand(
            req.name(),
            req.method(),
            req.pathPattern(),
            req.upstreamUrl(),
            req.priority() != null ? req.priority() : 100,
            req.enabled() == null || req.enabled(),
            req.expectedVersion()),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }

  @DeleteMapping("/{routeId}")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  public void delete(
      @PathVariable UUID tenantId,
      @PathVariable UUID routeId,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "route:write");
    routeService.deleteRoute(
        tenantId,
        routeId,
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR),
        (String) httpReq.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR));
  }
}
