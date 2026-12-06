package com.sentinel.arbiter.policyengine.internal;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PolicyVersionRepository extends JpaRepository<PolicyVersionEntity, UUID> {
  List<PolicyVersionEntity> findAllByPolicyIdOrderByVersionDesc(UUID policyId);
}
