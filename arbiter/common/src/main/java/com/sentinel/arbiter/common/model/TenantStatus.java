package com.sentinel.arbiter.common.model;

public enum TenantStatus {
  ACTIVE,
  SUSPENDED;

  public com.sentinel.proto.v1.TenantStatus toProto() {
    return switch (this) {
      case ACTIVE -> com.sentinel.proto.v1.TenantStatus.TENANT_STATUS_ACTIVE;
      case SUSPENDED -> com.sentinel.proto.v1.TenantStatus.TENANT_STATUS_SUSPENDED;
    };
  }
}
