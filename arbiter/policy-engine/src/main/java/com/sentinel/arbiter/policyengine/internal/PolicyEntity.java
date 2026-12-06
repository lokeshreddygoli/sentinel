package com.sentinel.arbiter.policyengine.internal;

import com.sentinel.arbiter.common.model.EnforcementMode;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "rate_limit_policies")
public class PolicyEntity {

  @Id private UUID id;

  @Column(name = "tenant_id", nullable = false)
  private UUID tenantId;

  @Column(name = "route_id")
  private UUID routeId;

  @Column(nullable = false, length = 160)
  private String name;

  @Column(name = "requests_per_second", nullable = false)
  private double requestsPerSecond;

  @Column(name = "burst_capacity", nullable = false)
  private long burstCapacity;

  @Column(name = "quota_limit", nullable = false)
  private long quotaLimit;

  @Column(name = "quota_window_seconds", nullable = false)
  private long quotaWindowSeconds;

  @Enumerated(EnumType.STRING)
  @Column(name = "enforcement_mode", nullable = false, length = 24)
  private EnforcementMode enforcementMode;

  @Column(name = "request_cost", nullable = false)
  private long requestCost;

  @Column(nullable = false)
  private int priority;

  @Column(nullable = false)
  private boolean enabled;

  @Column(nullable = false)
  private boolean deleted;

  @Version
  @Column(nullable = false)
  private long version;

  @Column(name = "effective_from", nullable = false)
  private Instant effectiveFrom;

  @Column(name = "created_at", nullable = false, updatable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected PolicyEntity() {}

  public PolicyEntity(
      UUID id,
      UUID tenantId,
      UUID routeId,
      String name,
      double requestsPerSecond,
      long burstCapacity,
      long quotaLimit,
      long quotaWindowSeconds,
      EnforcementMode enforcementMode,
      long requestCost,
      int priority,
      boolean enabled,
      Instant effectiveFrom,
      Instant now) {
    this.id = id;
    this.tenantId = tenantId;
    this.routeId = routeId;
    this.name = name;
    this.requestsPerSecond = requestsPerSecond;
    this.burstCapacity = burstCapacity;
    this.quotaLimit = quotaLimit;
    this.quotaWindowSeconds = quotaWindowSeconds;
    this.enforcementMode = enforcementMode;
    this.requestCost = requestCost;
    this.priority = priority;
    this.enabled = enabled;
    this.deleted = false;
    this.effectiveFrom = effectiveFrom;
    this.createdAt = now;
    this.updatedAt = now;
  }

  public UUID getId() {
    return id;
  }

  public UUID getTenantId() {
    return tenantId;
  }

  public UUID getRouteId() {
    return routeId;
  }

  public void setRouteId(UUID routeId) {
    this.routeId = routeId;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public double getRequestsPerSecond() {
    return requestsPerSecond;
  }

  public void setRequestsPerSecond(double requestsPerSecond) {
    this.requestsPerSecond = requestsPerSecond;
  }

  public long getBurstCapacity() {
    return burstCapacity;
  }

  public void setBurstCapacity(long burstCapacity) {
    this.burstCapacity = burstCapacity;
  }

  public long getQuotaLimit() {
    return quotaLimit;
  }

  public void setQuotaLimit(long quotaLimit) {
    this.quotaLimit = quotaLimit;
  }

  public long getQuotaWindowSeconds() {
    return quotaWindowSeconds;
  }

  public void setQuotaWindowSeconds(long quotaWindowSeconds) {
    this.quotaWindowSeconds = quotaWindowSeconds;
  }

  public EnforcementMode getEnforcementMode() {
    return enforcementMode;
  }

  public void setEnforcementMode(EnforcementMode enforcementMode) {
    this.enforcementMode = enforcementMode;
  }

  public long getRequestCost() {
    return requestCost;
  }

  public void setRequestCost(long requestCost) {
    this.requestCost = requestCost;
  }

  public int getPriority() {
    return priority;
  }

  public void setPriority(int priority) {
    this.priority = priority;
  }

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public boolean isDeleted() {
    return deleted;
  }

  public void setDeleted(boolean deleted) {
    this.deleted = deleted;
  }

  public long getVersion() {
    return version;
  }

  public Instant getEffectiveFrom() {
    return effectiveFrom;
  }

  public void setEffectiveFrom(Instant effectiveFrom) {
    this.effectiveFrom = effectiveFrom;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }
}
