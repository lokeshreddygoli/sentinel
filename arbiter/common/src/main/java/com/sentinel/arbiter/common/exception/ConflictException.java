package com.sentinel.arbiter.common.exception;

public class ConflictException extends SentinelException {
  public ConflictException(String message) {
    super("CONFLICT", 409, message);
  }
}
