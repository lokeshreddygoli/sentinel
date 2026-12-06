package com.sentinel.arbiter.common.model;

/** Quota enforcement mode controlling global aggregate overshoot bounds. */
public enum EnforcementMode {
  STRICT(0),
  BOUNDED_5(5),
  BOUNDED_20(20);

  private final int overshootPercent;

  EnforcementMode(int overshootPercent) {
    this.overshootPercent = overshootPercent;
  }

  public int overshootPercent() {
    return overshootPercent;
  }

  /**
   * Computes total authorized global budget for a fixed quota window: Q + floor((overshootPercent *
   * Q) / 100).
   */
  public long authorizedBudget(long quotaLimit) {
    if (quotaLimit < 0) {
      throw new IllegalArgumentException("quotaLimit must be non-negative");
    }
    if (overshootPercent == 0 || quotaLimit == 0) {
      return quotaLimit;
    }
    long extra = (quotaLimit * overshootPercent) / 100L;
    return Math.addExact(quotaLimit, extra);
  }

  public com.sentinel.proto.v1.EnforcementMode toProto() {
    return switch (this) {
      case STRICT -> com.sentinel.proto.v1.EnforcementMode.ENFORCEMENT_MODE_STRICT;
      case BOUNDED_5 -> com.sentinel.proto.v1.EnforcementMode.ENFORCEMENT_MODE_BOUNDED_5;
      case BOUNDED_20 -> com.sentinel.proto.v1.EnforcementMode.ENFORCEMENT_MODE_BOUNDED_20;
    };
  }

  public static EnforcementMode fromProto(com.sentinel.proto.v1.EnforcementMode proto) {
    return switch (proto) {
      case ENFORCEMENT_MODE_STRICT -> STRICT;
      case ENFORCEMENT_MODE_BOUNDED_5 -> BOUNDED_5;
      case ENFORCEMENT_MODE_BOUNDED_20 -> BOUNDED_20;
      default -> throw new IllegalArgumentException("Unsupported enforcement mode: " + proto);
    };
  }
}
