package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.rbacabac.ApiClientDto;
import com.sentinel.arbiter.rbacabac.ApiClientService;
import com.sentinel.arbiter.rbacabac.ApiClientService.ProvisionedClient;
import com.sentinel.arbiter.rbacabac.RbacAbacService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}")
public class ClientController {

  private final ApiClientService clientService;
  private final RbacAbacService rbacAbac;
  private final PrincipalContextResolver principalResolver;

  public ClientController(
      ApiClientService clientService,
      RbacAbacService rbacAbac,
      PrincipalContextResolver principalResolver) {
    this.clientService = clientService;
    this.rbacAbac = rbacAbac;
    this.principalResolver = principalResolver;
  }

  public record CreateClientRequest(@NotBlank @Size(max = 160) String clientName, String scopes) {}

  public record RotateSecretRequest(Long graceSeconds) {}

  public record RevokeClientRequest(String reason) {}

  public record RevokeTokenRequest(@NotBlank String jti, Instant expiresAt, String reason) {}

  @PostMapping("/clients")
  @ResponseStatus(HttpStatus.CREATED)
  public ProvisionedClient create(
      @PathVariable UUID tenantId,
      @Valid @RequestBody CreateClientRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "client:manage");
    return clientService.createClient(
        tenantId,
        req.clientName(),
        req.scopes(),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR));
  }

  @GetMapping("/clients")
  public List<ApiClientDto> list(@PathVariable UUID tenantId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "client:manage");
    return clientService.listClients(tenantId);
  }

  @GetMapping("/clients/{clientUuid}")
  public ApiClientDto get(
      @PathVariable UUID tenantId, @PathVariable UUID clientUuid, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "client:manage");
    return clientService.getClient(tenantId, clientUuid);
  }

  @PostMapping("/clients/{clientUuid}/rotate-secret")
  public ProvisionedClient rotateSecret(
      @PathVariable UUID tenantId,
      @PathVariable UUID clientUuid,
      @RequestBody(required = false) RotateSecretRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "client:manage");
    Duration grace =
        req != null && req.graceSeconds() != null && req.graceSeconds() > 0
            ? Duration.ofSeconds(req.graceSeconds())
            : Duration.ofMinutes(15);
    return clientService.rotateSecret(
        tenantId,
        clientUuid,
        grace,
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR));
  }

  @PostMapping("/clients/{clientUuid}/revoke")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  public void revokeClient(
      @PathVariable UUID tenantId,
      @PathVariable UUID clientUuid,
      @RequestBody(required = false) RevokeClientRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "client:manage");
    clientService.revokeClient(
        tenantId,
        clientUuid,
        req != null ? req.reason() : null,
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR));
  }

  @PostMapping("/tokens/revoke")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  public void revokeToken(
      @PathVariable UUID tenantId,
      @Valid @RequestBody RevokeTokenRequest req,
      Authentication auth,
      HttpServletRequest httpReq) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "client:manage");
    clientService.revokeTokenJti(
        tenantId,
        req.jti(),
        req.expiresAt(),
        req.reason(),
        principal.principalId(),
        (String) httpReq.getAttribute(TraceCorrelationFilter.TRACE_ID_ATTR));
  }
}
