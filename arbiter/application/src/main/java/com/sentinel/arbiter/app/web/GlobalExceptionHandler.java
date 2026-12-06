package com.sentinel.arbiter.app.web;

import com.sentinel.arbiter.common.exception.SentinelException;
import com.sentinel.arbiter.common.security.SensitiveDataRedactor;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

  public record ApiError(String errorCode, String message, String requestId, Instant timestamp) {}

  @ExceptionHandler(SentinelException.class)
  public ResponseEntity<ApiError> handleDomain(SentinelException ex, HttpServletRequest req) {
    String reqId = (String) req.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR);
    return ResponseEntity.status(ex.httpStatus())
        .body(
            new ApiError(
                ex.errorCode(),
                SensitiveDataRedactor.redact(ex.getMessage()),
                reqId,
                Instant.now()));
  }

  @ExceptionHandler(OptimisticLockingFailureException.class)
  public ResponseEntity<ApiError> handleOptimisticLock(
      OptimisticLockingFailureException ex, HttpServletRequest req) {
    String reqId = (String) req.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR);
    return ResponseEntity.status(HttpStatus.CONFLICT)
        .body(
            new ApiError(
                "OPTIMISTIC_LOCK_CONFLICT",
                "Resource was modified concurrently; fetch latest version and retry",
                reqId,
                Instant.now()));
  }

  @ExceptionHandler(MethodArgumentNotValidException.class)
  public ResponseEntity<ApiError> handleValidation(
      MethodArgumentNotValidException ex, HttpServletRequest req) {
    String reqId = (String) req.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR);
    String msg =
        ex.getBindingResult().getFieldErrors().stream()
            .findFirst()
            .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
            .orElse("Invalid request payload");
    return ResponseEntity.status(HttpStatus.BAD_REQUEST)
        .body(new ApiError("VALIDATION_ERROR", msg, reqId, Instant.now()));
  }

  @ExceptionHandler(IllegalArgumentException.class)
  public ResponseEntity<ApiError> handleIllegalArgument(
      IllegalArgumentException ex, HttpServletRequest req) {
    String reqId = (String) req.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR);
    return ResponseEntity.status(HttpStatus.BAD_REQUEST)
        .body(
            new ApiError(
                "BAD_REQUEST",
                SensitiveDataRedactor.redact(ex.getMessage()),
                reqId,
                Instant.now()));
  }

  @ExceptionHandler(HttpMessageNotReadableException.class)
  public ResponseEntity<ApiError> handleUnreadable(
      HttpMessageNotReadableException ex, HttpServletRequest req) {
    String reqId = (String) req.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR);
    return ResponseEntity.status(HttpStatus.BAD_REQUEST)
        .body(new ApiError("MALFORMED_REQUEST", "Invalid JSON request body", reqId, Instant.now()));
  }

  @ExceptionHandler(DataIntegrityViolationException.class)
  public ResponseEntity<ApiError> handleIntegrity(
      DataIntegrityViolationException ex, HttpServletRequest req) {
    String reqId = (String) req.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR);
    return ResponseEntity.status(HttpStatus.CONFLICT)
        .body(
            new ApiError(
                "DATA_INTEGRITY_CONFLICT",
                "Operation conflicts with existing data constraints",
                reqId,
                Instant.now()));
  }

  @ExceptionHandler(DataAccessException.class)
  public ResponseEntity<ApiError> handleDatabaseError(
      DataAccessException ex, HttpServletRequest req) {
    String reqId = (String) req.getAttribute(TraceCorrelationFilter.REQUEST_ID_ATTR);
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
        .body(
            new ApiError(
                "DATABASE_UNAVAILABLE",
                "Control-plane storage temporarily unavailable",
                reqId,
                Instant.now()));
  }
}
