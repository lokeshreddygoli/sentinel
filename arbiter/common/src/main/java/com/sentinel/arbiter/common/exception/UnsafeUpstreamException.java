package com.sentinel.arbiter.common.exception;

public class UnsafeUpstreamException extends SentinelException {
  public UnsafeUpstreamException(String message) {
    super("UNSAFE_UPSTREAM_URL", 400, message);
  }
}
