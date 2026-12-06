package com.sentinel.arbiter.policyengine;

import com.sentinel.arbiter.common.exception.ConflictException;
import com.sentinel.arbiter.common.exception.ResourceNotFoundException;
import com.sentinel.arbiter.common.exception.ValidationException;
import com.sentinel.arbiter.common.model.TenantStatus;
import com.sentinel.arbiter.common.port.AuditLogPort;
import com.sentinel.arbiter.common.port.OutboxPublisherPort;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.policyengine.internal.TenantEntity;
import com.sentinel.arbiter.policyengine.internal.TenantRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class TenantService {

  private final TenantRepository tenantRepository;
  private final OutboxPublisherPort outboxPublisher;
  private final AuditLogPort auditLog;
  private final TimeProvider clock;

  public TenantService(
      TenantRepository tenantRepository,
      OutboxPublisherPort outboxPublisher,
      AuditLogPort auditLog,
      TimeProvider clock) {
    this.tenantRepository = tenantRepository;
    this.outboxPublisher = outboxPublisher;
    this.auditLog = auditLog;
    this.clock = clock;
  }

  @Transactional
  public TenantDto createTenant(String name, String actorId, String traceId, String requestId) {
    String cleanName = validateName(name);
    if (tenantRepository.existsByNameIgnoreCase(cleanName)) {
      throw new ConflictException("Tenant with name '" + cleanName + "' already exists");
    }
    Instant now = clock.now();
    TenantEntity entity =
        tenantRepository.saveAndFlush(
            new TenantEntity(UUID.randomUUID(), cleanName, TenantStatus.ACTIVE, now));
    TenantDto dto = toDto(entity);
    outboxPublisher.enqueue(
        "TENANT_UPSERTED", "TENANT", dto.id().toString(), dto.id(), Map.of("tenant", dto));
    auditLog.record(
        new AuditLogPort.AuditEntry(
            dto.id(),
            actorId,
            "ADMIN",
            "TENANT_CREATE",
            "TENANT",
            dto.id().toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of("name", cleanName)));
    return dto;
  }

  @Transactional(readOnly = true)
  public TenantDto getTenant(UUID id) {
    return tenantRepository
        .findById(id)
        .map(TenantService::toDto)
        .orElseThrow(() -> new ResourceNotFoundException("Tenant not found: " + id));
  }

  @Transactional(readOnly = true)
  public List<TenantDto> listTenants(int page, int size) {
    int clampedSize = Math.min(Math.max(size, 1), 200);
    return tenantRepository
        .findAll(PageRequest.of(Math.max(page, 0), clampedSize, Sort.by("createdAt").descending()))
        .stream()
        .map(TenantService::toDto)
        .toList();
  }

  @Transactional
  public TenantDto updateTenant(
      UUID id,
      String name,
      long expectedVersion,
      String actorId,
      String traceId,
      String requestId) {
    String cleanName = validateName(name);
    TenantEntity entity =
        tenantRepository
            .findById(id)
            .orElseThrow(() -> new ResourceNotFoundException("Tenant not found: " + id));
    if (entity.getVersion() != expectedVersion) {
      throw new ConflictException(
          "Tenant version conflict: expected "
              + expectedVersion
              + " but found "
              + entity.getVersion());
    }
    tenantRepository
        .findByNameIgnoreCase(cleanName)
        .filter(other -> !other.getId().equals(id))
        .ifPresent(
            other -> {
              throw new ConflictException("Tenant name already in use: " + cleanName);
            });
    entity.setName(cleanName);
    entity.setUpdatedAt(clock.now());
    TenantEntity saved = tenantRepository.saveAndFlush(entity);
    TenantDto dto = toDto(saved);
    outboxPublisher.enqueue(
        "TENANT_UPSERTED", "TENANT", dto.id().toString(), dto.id(), Map.of("tenant", dto));
    auditLog.record(
        new AuditLogPort.AuditEntry(
            dto.id(),
            actorId,
            "ADMIN",
            "TENANT_UPDATE",
            "TENANT",
            dto.id().toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of("name", cleanName, "version", dto.version())));
    return dto;
  }

  @Transactional
  public TenantDto setStatus(
      UUID id, TenantStatus status, String actorId, String traceId, String requestId) {
    TenantEntity entity =
        tenantRepository
            .findById(id)
            .orElseThrow(() -> new ResourceNotFoundException("Tenant not found: " + id));
    entity.setStatus(status);
    entity.setUpdatedAt(clock.now());
    TenantEntity saved = tenantRepository.saveAndFlush(entity);
    TenantDto dto = toDto(saved);
    outboxPublisher.enqueue(
        "TENANT_UPSERTED", "TENANT", dto.id().toString(), dto.id(), Map.of("tenant", dto));
    auditLog.record(
        new AuditLogPort.AuditEntry(
            dto.id(),
            actorId,
            "ADMIN",
            status == TenantStatus.ACTIVE ? "TENANT_ACTIVATE" : "TENANT_SUSPEND",
            "TENANT",
            dto.id().toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of("status", status.name(), "version", dto.version())));
    return dto;
  }

  private static String validateName(String name) {
    if (name == null || name.isBlank() || name.trim().length() > 120) {
      throw new ValidationException("Tenant name must be 1..120 non-blank characters");
    }
    return name.trim();
  }

  static TenantDto toDto(TenantEntity e) {
    return new TenantDto(
        e.getId(), e.getName(), e.getStatus(), e.getVersion(), e.getCreatedAt(), e.getUpdatedAt());
  }
}
