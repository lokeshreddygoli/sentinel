package com.sentinel.arbiter.policyengine;

import com.sentinel.arbiter.common.exception.ConflictException;
import com.sentinel.arbiter.common.exception.ResourceNotFoundException;
import com.sentinel.arbiter.common.exception.ValidationException;
import com.sentinel.arbiter.common.port.AuditLogPort;
import com.sentinel.arbiter.common.port.OutboxPublisherPort;
import com.sentinel.arbiter.common.security.UpstreamUrlValidator;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.policyengine.internal.PolicyRepository;
import com.sentinel.arbiter.policyengine.internal.RouteEntity;
import com.sentinel.arbiter.policyengine.internal.RouteRepository;
import com.sentinel.arbiter.policyengine.internal.TenantRepository;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class RouteService {

  private static final Set<String> ALLOWED_METHODS =
      Set.of("ANY", "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS");

  private final RouteRepository routeRepository;
  private final PolicyRepository policyRepository;
  private final TenantRepository tenantRepository;
  private final UpstreamUrlValidator upstreamUrlValidator;
  private final OutboxPublisherPort outboxPublisher;
  private final AuditLogPort auditLog;
  private final TimeProvider clock;

  public RouteService(
      RouteRepository routeRepository,
      PolicyRepository policyRepository,
      TenantRepository tenantRepository,
      UpstreamUrlValidator upstreamUrlValidator,
      OutboxPublisherPort outboxPublisher,
      AuditLogPort auditLog,
      TimeProvider clock) {
    this.routeRepository = routeRepository;
    this.policyRepository = policyRepository;
    this.tenantRepository = tenantRepository;
    this.upstreamUrlValidator = upstreamUrlValidator;
    this.outboxPublisher = outboxPublisher;
    this.auditLog = auditLog;
    this.clock = clock;
  }

  public record CreateRouteCommand(
      UUID tenantId,
      String name,
      String method,
      String pathPattern,
      String upstreamUrl,
      int priority,
      boolean enabled) {}

  public record UpdateRouteCommand(
      String name,
      String method,
      String pathPattern,
      String upstreamUrl,
      int priority,
      boolean enabled,
      long expectedVersion) {}

  @Transactional
  public RouteDto createRoute(
      CreateRouteCommand cmd, String actorId, String traceId, String requestId) {
    if (!tenantRepository.existsById(cmd.tenantId())) {
      throw new ResourceNotFoundException("Tenant not found: " + cmd.tenantId());
    }
    String method = normalizeMethod(cmd.method());
    String path = normalizePath(cmd.pathPattern());
    String upstream = upstreamUrlValidator.validate(cmd.upstreamUrl()).toString();
    String name = validateName(cmd.name());

    if (routeRepository.existsByTenantIdAndMethodAndPathPattern(cmd.tenantId(), method, path)) {
      throw new ConflictException("Route already exists for " + method + " " + path);
    }

    Instant now = clock.now();
    RouteEntity saved =
        routeRepository.saveAndFlush(
            new RouteEntity(
                UUID.randomUUID(),
                cmd.tenantId(),
                name,
                method,
                path,
                upstream,
                cmd.priority(),
                cmd.enabled(),
                now));
    RouteDto dto = toDto(saved);
    outboxPublisher.enqueue(
        "ROUTE_UPSERTED",
        "ROUTE",
        dto.id().toString(),
        dto.tenantId(),
        Map.of("route", dto, "deleted", false));
    auditLog.record(
        new AuditLogPort.AuditEntry(
            dto.tenantId(),
            actorId,
            "ADMIN",
            "ROUTE_CREATE",
            "ROUTE",
            dto.id().toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of("method", method, "pathPattern", path, "upstreamUrl", upstream)));
    return dto;
  }

  @Transactional(readOnly = true)
  public RouteDto getRoute(UUID tenantId, UUID routeId) {
    RouteEntity entity =
        routeRepository
            .findById(routeId)
            .filter(r -> r.getTenantId().equals(tenantId))
            .orElseThrow(() -> new ResourceNotFoundException("Route not found: " + routeId));
    return toDto(entity);
  }

  @Transactional(readOnly = true)
  public List<RouteDto> listRoutesByTenant(UUID tenantId) {
    return routeRepository.findAllByTenantIdOrderByPriorityAscCreatedAtAsc(tenantId).stream()
        .map(RouteService::toDto)
        .toList();
  }

  @Transactional
  public RouteDto updateRoute(
      UUID tenantId,
      UUID routeId,
      UpdateRouteCommand cmd,
      String actorId,
      String traceId,
      String requestId) {
    RouteEntity entity =
        routeRepository
            .findById(routeId)
            .filter(r -> r.getTenantId().equals(tenantId))
            .orElseThrow(() -> new ResourceNotFoundException("Route not found: " + routeId));
    if (entity.getVersion() != cmd.expectedVersion()) {
      throw new ConflictException(
          "Route version conflict: expected "
              + cmd.expectedVersion()
              + " but found "
              + entity.getVersion());
    }
    String method = normalizeMethod(cmd.method());
    String path = normalizePath(cmd.pathPattern());
    String upstream = upstreamUrlValidator.validate(cmd.upstreamUrl()).toString();
    String name = validateName(cmd.name());

    if ((!entity.getMethod().equals(method) || !entity.getPathPattern().equals(path))
        && routeRepository.existsByTenantIdAndMethodAndPathPattern(tenantId, method, path)) {
      throw new ConflictException("Route already exists for " + method + " " + path);
    }

    entity.setName(name);
    entity.setMethod(method);
    entity.setPathPattern(path);
    entity.setUpstreamUrl(upstream);
    entity.setPriority(cmd.priority());
    entity.setEnabled(cmd.enabled());
    entity.setUpdatedAt(clock.now());
    RouteDto dto = toDto(routeRepository.saveAndFlush(entity));
    outboxPublisher.enqueue(
        "ROUTE_UPSERTED",
        "ROUTE",
        dto.id().toString(),
        dto.tenantId(),
        Map.of("route", dto, "deleted", false));
    auditLog.record(
        new AuditLogPort.AuditEntry(
            dto.tenantId(),
            actorId,
            "ADMIN",
            "ROUTE_UPDATE",
            "ROUTE",
            dto.id().toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of("method", method, "pathPattern", path, "version", dto.version())));
    return dto;
  }

  @Transactional
  public void deleteRoute(
      UUID tenantId, UUID routeId, String actorId, String traceId, String requestId) {
    RouteEntity entity =
        routeRepository
            .findById(routeId)
            .filter(r -> r.getTenantId().equals(tenantId))
            .orElseThrow(() -> new ResourceNotFoundException("Route not found: " + routeId));
    if (policyRepository.existsByRouteIdAndDeletedFalse(routeId)) {
      throw new ConflictException(
          "Cannot delete route " + routeId + " while active policies still reference it");
    }
    RouteDto dto = toDto(entity);
    routeRepository.delete(entity);
    outboxPublisher.enqueue(
        "ROUTE_DELETED",
        "ROUTE",
        routeId.toString(),
        tenantId,
        Map.of("route", dto, "deleted", true));
    auditLog.record(
        new AuditLogPort.AuditEntry(
            tenantId,
            actorId,
            "ADMIN",
            "ROUTE_DELETE",
            "ROUTE",
            routeId.toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of("pathPattern", dto.pathPattern())));
  }

  private static String normalizeMethod(String method) {
    if (method == null || method.isBlank()) {
      return "ANY";
    }
    String m = method.trim().toUpperCase(Locale.ROOT);
    if (!ALLOWED_METHODS.contains(m)) {
      throw new ValidationException("Unsupported HTTP method: " + m);
    }
    return m;
  }

  private static String normalizePath(String pathPattern) {
    if (pathPattern == null || pathPattern.isBlank() || !pathPattern.trim().startsWith("/")) {
      throw new ValidationException("Route pathPattern must start with '/'");
    }
    return pathPattern.trim();
  }

  private static String validateName(String name) {
    if (name == null || name.isBlank() || name.trim().length() > 120) {
      throw new ValidationException("Route name must be 1..120 characters");
    }
    return name.trim();
  }

  static RouteDto toDto(RouteEntity e) {
    return new RouteDto(
        e.getId(),
        e.getTenantId(),
        e.getName(),
        e.getMethod(),
        e.getPathPattern(),
        e.getUpstreamUrl(),
        e.getPriority(),
        e.isEnabled(),
        e.getVersion(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }
}
