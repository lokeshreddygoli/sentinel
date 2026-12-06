package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.app.audit.PostgresAuditService;
import com.sentinel.arbiter.app.audit.PostgresAuditService.AuditLogView;
import com.sentinel.arbiter.app.security.PrincipalContextResolver;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.leasemanager.LeaseManagerService;
import com.sentinel.arbiter.leasemanager.QuotaLeaseDto;
import com.sentinel.arbiter.leasemanager.QuotaWindowDto;
import com.sentinel.arbiter.leasemanager.UsageIngestionService;
import com.sentinel.arbiter.leasemanager.UsageIngestionService.UsageAnalyticsRow;
import com.sentinel.arbiter.rbacabac.RbacAbacService;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Tenant-scoped read endpoints for quota windows, leases, usage aggregates, and audit logs. */
@RestController
@RequestMapping("/api/v1/tenants/{tenantId}")
public class TenantObservabilityController {

  private final LeaseManagerService leaseManager;
  private final UsageIngestionService usageIngestion;
  private final PostgresAuditService auditService;
  private final RbacAbacService rbacAbac;
  private final PrincipalContextResolver principalResolver;
  private final TimeProvider clock;

  public TenantObservabilityController(
      LeaseManagerService leaseManager,
      UsageIngestionService usageIngestion,
      PostgresAuditService auditService,
      RbacAbacService rbacAbac,
      PrincipalContextResolver principalResolver,
      TimeProvider clock) {
    this.leaseManager = leaseManager;
    this.usageIngestion = usageIngestion;
    this.auditService = auditService;
    this.rbacAbac = rbacAbac;
    this.principalResolver = principalResolver;
    this.clock = clock;
  }

  @GetMapping("/leases")
  public List<QuotaLeaseDto> listLeases(@PathVariable UUID tenantId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "lease:read");
    return leaseManager.listLeases(tenantId);
  }

  @GetMapping("/quota-windows")
  public List<QuotaWindowDto> listQuotaWindows(@PathVariable UUID tenantId, Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "lease:read");
    return leaseManager.listQuotaWindows(tenantId);
  }

  @GetMapping("/usage")
  public List<UsageAnalyticsRow> queryUsage(
      @PathVariable UUID tenantId,
      @RequestParam(required = false) Instant from,
      @RequestParam(required = false) Instant to,
      @RequestParam(defaultValue = "60") int bucketSeconds,
      @RequestParam(defaultValue = "0") int page,
      @RequestParam(defaultValue = "100") int size,
      Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "analytics:read");
    Instant now = clock.now();
    Instant effectiveFrom = from != null ? from : now.minus(24, ChronoUnit.HOURS);
    Instant effectiveTo = to != null ? to : now.plus(5, ChronoUnit.MINUTES);
    return usageIngestion.queryUsageAnalytics(
        tenantId, effectiveFrom, effectiveTo, bucketSeconds, page, size);
  }

  @GetMapping("/audit-logs")
  public List<AuditLogView> searchAuditLogs(
      @PathVariable UUID tenantId,
      @RequestParam(required = false) String actorId,
      @RequestParam(required = false) String action,
      @RequestParam(required = false) Instant from,
      @RequestParam(required = false) Instant to,
      @RequestParam(defaultValue = "0") int page,
      @RequestParam(defaultValue = "50") int size,
      Authentication auth) {
    var principal = principalResolver.resolve(auth, Map.of());
    rbacAbac.authorize(principal, tenantId, "audit:read");
    return auditService.search(tenantId, actorId, action, from, to, page, size);
  }
}
