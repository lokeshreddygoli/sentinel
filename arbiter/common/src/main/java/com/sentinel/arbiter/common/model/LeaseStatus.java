package com.sentinel.arbiter.common.model;

public enum LeaseStatus {
  ACTIVE,
  RELEASED,
  EXPIRED_UNCERTAIN,
  FENCED;

  public com.sentinel.proto.v1.LeaseStatus toProto() {
    return switch (this) {
      case ACTIVE -> com.sentinel.proto.v1.LeaseStatus.LEASE_STATUS_ACTIVE;
      case RELEASED -> com.sentinel.proto.v1.LeaseStatus.LEASE_STATUS_RELEASED;
      case EXPIRED_UNCERTAIN -> com.sentinel.proto.v1.LeaseStatus.LEASE_STATUS_EXPIRED_UNCERTAIN;
      case FENCED -> com.sentinel.proto.v1.LeaseStatus.LEASE_STATUS_FENCED;
    };
  }
}
