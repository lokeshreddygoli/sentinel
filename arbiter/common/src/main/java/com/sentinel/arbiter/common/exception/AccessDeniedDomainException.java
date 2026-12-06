package com.sentinel.arbiter.common.exception;

public class AccessDeniedDomainException extends SentinelException {
  public AccessDeniedDomainException(String message) {
    super("ACCESS_DENIED", 403, message);
  }
}
