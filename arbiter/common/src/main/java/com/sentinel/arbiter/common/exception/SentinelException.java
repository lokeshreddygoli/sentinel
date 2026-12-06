package com.sentinel.arbiter.common.exception;

/** Base domain exception mapped cleanly to HTTP/gRPC error responses. */
public abstract class SentinelException extends RuntimeException {
  private final String errorCode;
  private final int httpStatus;

  protected SentinelException(String errorCode, int httpStatus, String message) {
    super(message);
    this.errorCode = errorCode;
    this.httpStatus = httpStatus;
  }

  public String errorCode() {
    return errorCode;
  }

  public int httpStatus() {
    return httpStatus;
  }
}
