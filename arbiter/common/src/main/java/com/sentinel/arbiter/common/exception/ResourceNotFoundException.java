package com.sentinel.arbiter.common.exception;

public class ResourceNotFoundException extends SentinelException {
  public ResourceNotFoundException(String message) {
    super("RESOURCE_NOT_FOUND", 404, message);
  }
}
