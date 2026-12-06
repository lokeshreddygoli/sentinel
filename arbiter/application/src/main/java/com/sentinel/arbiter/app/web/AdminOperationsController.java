package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.app.audit.DataRetentionService;
import com.sentinel.arbiter.app.audit.DataRetentionService.RetentionExportResult;
import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.forecastservice.StatisticalForecastService;
import com.sentinel.arbiter.forecastservice.StatisticalForecastService.ForecastReport;
import com.sentinel.arbiter.leasemanager.GatewayNodeDto;
import com.sentinel.arbiter.leasemanager.LeaseManagerService;
import com.sentinel.arbiter.leasemanager.UsageIngestionService;
import com.sentinel.arbiter.leasemanager.UsageIngestionService.FailedEventDto;
import com.sentinel.arbiter.rbacabac.JwtSigningKeyService;
import com.sentinel.arbiter.rbacabac.RbacAbacService;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpHeaders;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operational APIs for failed-event quarantine replay, retention exports, keys, RBAC/ABAC, and
 * forecasts.
 */
@RestController
@RequestMapping("/api/v1")
public class AdminOperationsController {

  private final UsageIngestionService usageIngestion;
  private final DataRetentionService retentionService;
  private final JwtSigningKeyService keyService;
  private final RbacAbacService rbacAbac;
  private final LeaseManagerService leaseManager;
  private final StatisticalForecastService forecastService;
  private final PrincipalContextResolver principalResolver;
  private final TimeProvider clock;

  public AdminOperationsController(
      UsageIngestionService usageIngestion,
      DataRetentionService retentionService,
      JwtSigningKeyService keyService,
      RbacAbacService rbacAbac,
      LeaseManagerService leaseManager,
      StatisticalForecastService forecastService,
      PrincipalContextResolver principalResolver,
      TimeProvider clock) {
    this.usageIngestion = usageIngestion;
    this.retentionService = retentionService;
    this.keyService = keyService;
    this.rbacAbac = rbacAbac;
    this.leaseManager = leaseManager;
    this.forecastService = forecastService;
    this.principalResolver = principalResolver;
    this.clock = clock;
  }

  public record AssignRoleRequest(
      @NotBlank String principalId, UUID tenantId, @NotBlank String roleName) {}

  public record SetAttributeRequest(
      @NotBlank String principalId, UUID tenantId, @NotBlank String key, @NotBlank String value) {}

  public record ArchiveRequest(Instant cutoff, Boolean purge) {}

  @GetMapping("/admin/failed-events")
  public List<FailedEventDto> listFailedEvents(
      @RequestParam(defaultValue = "QUARANTINED") String status,
      @RequestParam(defaultValue = "0") int page,
      @RequestParam(defaultValue = "50") int size,
      Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "admin:operations");
    return usageIngestion.listFailedEvents(status, page, size);
  }

  @PostMapping("/admin/failed-events/{id}/replay")
  public Map<String, Object> replayFailedEvent(@PathVariable UUID id, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "admin:operations");
    boolean replayed = usageIngestion.replayFailedEvent(id);
    return Map.of("id", id.toString(), "replayed", replayed);
  }

  @PostMapping("/admin/retention/archive-export")
  public RetentionExportResult runArchiveExport(
      @RequestBody(required = false) ArchiveRequest req, Authentication auth) throws IOException {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "admin:operations");
    Instant cutoff =
        req != null && req.cutoff() != null ? req.cutoff() : clock.now().minus(30, ChronoUnit.DAYS);
    boolean purge = req == null || req.purge() == null || req.purge();
    return retentionService.archiveAndPurgeOlderThan(cutoff, purge);
  }

  @GetMapping("/admin/exports/usage")
  public void exportUsageGzip(
      @RequestParam(required = false) UUID tenantId,
      @RequestParam(required = false) Instant from,
      @RequestParam(required = false) Instant to,
      Authentication auth,
      HttpServletResponse response)
      throws IOException {
    var principal = principalResolver.resolve(auth, Map.of());
    if (tenantId != null) {
      rbacAbac.authorize(principal, tenantId, "analytics:read");
    } else {
      rbacAbac.authorize(principal, null, "admin:operations");
    }
    Instant effectiveFrom = from != null ? from : clock.now().minus(30, ChronoUnit.DAYS);
    Instant effectiveTo = to != null ? to : clock.now().plus(1, ChronoUnit.MINUTES);
    response.setContentType("application/gzip");
    response.setHeader(
        HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"usage-export.jsonl.gz\"");
    retentionService.streamCompressedUsageExport(
        tenantId, effectiveFrom, effectiveTo, response.getOutputStream());
  }

  @PostMapping("/admin/keys/rotate")
  public Map<String, String> rotateJwtSigningKey(Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "admin:operations");
    String newKid = keyService.rotateKey();
    return Map.of("activeKeyId", newKid);
  }

  @PostMapping("/admin/rbac/roles")
  public Map<String, String> assignRole(
      @Valid @RequestBody AssignRoleRequest req, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "admin:operations");
    rbacAbac.assignRole(req.principalId(), req.tenantId(), req.roleName());
    return Map.of("status", "ASSIGNED");
  }

  @PostMapping("/admin/rbac/attributes")
  public Map<String, String> setAttribute(
      @Valid @RequestBody SetAttributeRequest req, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "admin:operations");
    rbacAbac.setAttribute(req.principalId(), req.tenantId(), req.key(), req.value());
    return Map.of("status", "SET");
  }

  @GetMapping("/admin/gateways")
  public List<GatewayNodeDto> listGateways(Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, null, "admin:operations");
    return leaseManager.listGatewayNodes();
  }

  @GetMapping("/tenants/{tenantId}/forecast")
  public ForecastReport getTenantForecast(
      @PathVariable UUID tenantId,
      @RequestParam(required = false) UUID policyId,
      Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "analytics:read");
    return forecastService.forecastDemand(tenantId, policyId, clock.now());
  }
}
