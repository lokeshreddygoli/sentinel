package com.sentinel.arbiter.policyengine.internal;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface TenantRepository extends JpaRepository<TenantEntity, UUID> {
  boolean existsByNameIgnoreCase(String name);

  Optional<TenantEntity> findByNameIgnoreCase(String name);
}
