package com.sentinel.arbiter.policyengine.internal;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface RouteRepository extends JpaRepository<RouteEntity, UUID> {
  List<RouteEntity> findAllByTenantIdOrderByPriorityAscCreatedAtAsc(UUID tenantId);

  List<RouteEntity> findAllByEnabledTrueOrderByPriorityAsc();

  boolean existsByTenantIdAndMethodAndPathPattern(UUID tenantId, String method, String pathPattern);
}
