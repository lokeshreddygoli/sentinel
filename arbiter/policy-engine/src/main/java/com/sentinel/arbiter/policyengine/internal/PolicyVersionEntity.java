package com.sentinel.arbiter.policyengine.internal;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "policy_versions")
public class PolicyVersionEntity {

  @Id private UUID id;

  @Column(name = "policy_id", nullable = false)
  private UUID policyId;

  @Column(name = "tenant_id", nullable = false)
  private UUID tenantId;

  @Column(name = "route_id")
  private UUID routeId;

  @Column(nullable = false)
  private long version;

  @JdbcTypeCode(SqlTypes.JSON)
  @Column(name = "snapshot_json", nullable = false, columnDefinition = "jsonb")
  private String snapshotJson;

  @Column(name = "change_type", nullable = false, length = 24)
  private String changeType;

  @Column(name = "changed_by", nullable = false, length = 160)
  private String changedBy;

  @Column(name = "effective_from", nullable = false)
  private Instant effectiveFrom;

  @Column(name = "created_at", nullable = false, updatable = false)
  private Instant createdAt;

  protected PolicyVersionEntity() {}

  public PolicyVersionEntity(
      UUID id,
      UUID policyId,
      UUID tenantId,
      UUID routeId,
      long version,
      String snapshotJson,
      String changeType,
      String changedBy,
      Instant effectiveFrom,
      Instant createdAt) {
    this.id = id;
    this.policyId = policyId;
    this.tenantId = tenantId;
    this.routeId = routeId;
    this.version = version;
    this.snapshotJson = snapshotJson;
    this.changeType = changeType;
    this.changedBy = changedBy;
    this.effectiveFrom = effectiveFrom;
    this.createdAt = createdAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getPolicyId() {
    return policyId;
  }

  public UUID getTenantId() {
    return tenantId;
  }

  public UUID getRouteId() {
    return routeId;
  }

  public long getVersion() {
    return version;
  }

  public String getSnapshotJson() {
    return snapshotJson;
  }

  public String getChangeType() {
    return changeType;
  }

  public String getChangedBy() {
    return changedBy;
  }

  public Instant getEffectiveFrom() {
    return effectiveFrom;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }
}
