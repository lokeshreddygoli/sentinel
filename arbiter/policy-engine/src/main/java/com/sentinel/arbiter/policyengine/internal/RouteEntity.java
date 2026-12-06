package com.sentinel.arbiter.policyengine.internal;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "routes")
public class RouteEntity {

  @Id private UUID id;

  @Column(name = "tenant_id", nullable = false)
  private UUID tenantId;

  @Column(nullable = false, length = 120)
  private String name;

  @Column(nullable = false, length = 16)
  private String method;

  @Column(name = "path_pattern", nullable = false, length = 500)
  private String pathPattern;

  @Column(name = "upstream_url", nullable = false, length = 1000)
  private String upstreamUrl;

  @Column(nullable = false)
  private int priority;

  @Column(nullable = false)
  private boolean enabled;

  @Version
  @Column(nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false, updatable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected RouteEntity() {}

  public RouteEntity(
      UUID id,
      UUID tenantId,
      String name,
      String method,
      String pathPattern,
      String upstreamUrl,
      int priority,
      boolean enabled,
      Instant now) {
    this.id = id;
    this.tenantId = tenantId;
    this.name = name;
    this.method = method;
    this.pathPattern = pathPattern;
    this.upstreamUrl = upstreamUrl;
    this.priority = priority;
    this.enabled = enabled;
    this.createdAt = now;
    this.updatedAt = now;
  }

  public UUID getId() {
    return id;
  }

  public UUID getTenantId() {
    return tenantId;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getMethod() {
    return method;
  }

  public void setMethod(String method) {
    this.method = method;
  }

  public String getPathPattern() {
    return pathPattern;
  }

  public void setPathPattern(String pathPattern) {
    this.pathPattern = pathPattern;
  }

  public String getUpstreamUrl() {
    return upstreamUrl;
  }

  public void setUpstreamUrl(String upstreamUrl) {
    this.upstreamUrl = upstreamUrl;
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

  public long getVersion() {
    return version;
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
