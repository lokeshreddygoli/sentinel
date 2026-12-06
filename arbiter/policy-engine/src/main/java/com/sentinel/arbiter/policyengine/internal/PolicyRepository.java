package com.sentinel.arbiter.policyengine.internal;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PolicyRepository extends JpaRepository<PolicyEntity, UUID> {
  List<PolicyEntity> findAllByTenantIdAndDeletedFalseOrderByPriorityAscCreatedAtAsc(UUID tenantId);

  List<PolicyEntity> findAllByDeletedFalseOrderByPriorityAsc();

  boolean existsByTenantIdAndRouteIdAndPriorityAndEnabledTrueAndDeletedFalseAndIdNot(
      UUID tenantId, UUID routeId, int priority, UUID excludeId);

  boolean existsByTenantIdAndRouteIdIsNullAndPriorityAndEnabledTrueAndDeletedFalseAndIdNot(
      UUID tenantId, int priority, UUID excludeId);

  boolean existsByTenantIdAndNameIgnoreCaseAndDeletedFalse(UUID tenantId, String name);

  boolean existsByRouteIdAndDeletedFalse(UUID routeId);
}
