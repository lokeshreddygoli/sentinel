package com.sentinel.arbiter.policyengine;

import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.policyengine.internal.PolicyRepository;
import com.sentinel.arbiter.policyengine.internal.RouteRepository;
import com.sentinel.arbiter.policyengine.internal.TenantRepository;
import com.sentinel.proto.v1.PolicySpec;
import com.sentinel.proto.v1.RouteSpec;
import com.sentinel.proto.v1.TenantSummary;
import java.util.List;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Produces consistent protobuf state snapshots for Config Distribution. */
@Service
public class PolicySnapshotBuilder {

  private final TenantRepository tenantRepository;
  private final RouteRepository routeRepository;
  private final PolicyRepository policyRepository;

  public PolicySnapshotBuilder(
      TenantRepository tenantRepository,
      RouteRepository routeRepository,
      PolicyRepository policyRepository) {
    this.tenantRepository = tenantRepository;
    this.routeRepository = routeRepository;
    this.policyRepository = policyRepository;
  }

  @Transactional(readOnly = true)
  public List<TenantSummary> allTenants() {
    return tenantRepository.findAll().stream()
        .map(
            t ->
                TenantSummary.newBuilder()
                    .setTenantId(t.getId().toString())
                    .setName(t.getName())
                    .setStatus(t.getStatus().toProto())
                    .setVersion(t.getVersion())
                    .setUpdatedAt(TimeProvider.toProto(t.getUpdatedAt()))
                    .build())
        .toList();
  }

  @Transactional(readOnly = true)
  public List<RouteSpec> allEnabledRoutes() {
    return routeRepository.findAllByEnabledTrueOrderByPriorityAsc().stream()
        .map(
            r ->
                RouteSpec.newBuilder()
                    .setRouteId(r.getId().toString())
                    .setTenantId(r.getTenantId().toString())
                    .setName(r.getName())
                    .setMethod(r.getMethod())
                    .setPathPattern(r.getPathPattern())
                    .setUpstreamUrl(r.getUpstreamUrl())
                    .setPriority(r.getPriority())
                    .setEnabled(r.isEnabled())
                    .setVersion(r.getVersion())
                    .setUpdatedAt(TimeProvider.toProto(r.getUpdatedAt()))
                    .build())
        .toList();
  }

  @Transactional(readOnly = true)
  public List<PolicySpec> allActivePolicies() {
    return policyRepository.findAllByDeletedFalseOrderByPriorityAsc().stream()
        .map(
            p ->
                PolicySpec.newBuilder()
                    .setPolicyId(p.getId().toString())
                    .setTenantId(p.getTenantId().toString())
                    .setRouteId(p.getRouteId() != null ? p.getRouteId().toString() : "")
                    .setName(p.getName())
                    .setRequestsPerSecond(p.getRequestsPerSecond())
                    .setBurstCapacity(p.getBurstCapacity())
                    .setQuotaLimit(p.getQuotaLimit())
                    .setQuotaWindowSeconds(p.getQuotaWindowSeconds())
                    .setEnforcementMode(p.getEnforcementMode().toProto())
                    .setRequestCost(p.getRequestCost())
                    .setPriority(p.getPriority())
                    .setEnabled(p.isEnabled())
                    .setVersion(p.getVersion())
                    .setEffectiveFrom(TimeProvider.toProto(p.getEffectiveFrom()))
                    .setUpdatedAt(TimeProvider.toProto(p.getUpdatedAt()))
                    .build())
        .toList();
  }
}
