package com.sentinel.arbiter.common.exception;

public class ValidationException extends SentinelException {
  public ValidationException(String message) {
    super("VALIDATION_ERROR", 400, message);
  }
}
