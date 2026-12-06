package com.sentinel.arbiter.policyengine;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.arbiter.common.exception.ConflictException;
import com.sentinel.arbiter.common.exception.ResourceNotFoundException;
import com.sentinel.arbiter.common.exception.ValidationException;
import com.sentinel.arbiter.common.model.EnforcementMode;
import com.sentinel.arbiter.common.model.TenantStatus;
import com.sentinel.arbiter.common.port.AuditLogPort;
import com.sentinel.arbiter.common.port.OutboxPublisherPort;
import com.sentinel.arbiter.common.port.PolicyLookupPort;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.policyengine.internal.PolicyEntity;
import com.sentinel.arbiter.policyengine.internal.PolicyRepository;
import com.sentinel.arbiter.policyengine.internal.PolicyVersionEntity;
import com.sentinel.arbiter.policyengine.internal.PolicyVersionRepository;
import com.sentinel.arbiter.policyengine.internal.RouteRepository;
import com.sentinel.arbiter.policyengine.internal.TenantRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PolicyService implements PolicyLookupPort {

  private final PolicyRepository policyRepository;
  private final PolicyVersionRepository policyVersionRepository;
  private final TenantRepository tenantRepository;
  private final RouteRepository routeRepository;
  private final OutboxPublisherPort outboxPublisher;
  private final AuditLogPort auditLog;
  private final TimeProvider clock;
  private final ObjectMapper objectMapper;

  public PolicyService(
      PolicyRepository policyRepository,
      PolicyVersionRepository policyVersionRepository,
      TenantRepository tenantRepository,
      RouteRepository routeRepository,
      OutboxPublisherPort outboxPublisher,
      AuditLogPort auditLog,
      TimeProvider clock,
      ObjectMapper objectMapper) {
    this.policyRepository = policyRepository;
    this.policyVersionRepository = policyVersionRepository;
    this.tenantRepository = tenantRepository;
    this.routeRepository = routeRepository;
    this.outboxPublisher = outboxPublisher;
    this.auditLog = auditLog;
    this.clock = clock;
    this.objectMapper = objectMapper;
  }

  public record CreatePolicyCommand(
      UUID tenantId,
      UUID routeId,
      String name,
      double requestsPerSecond,
      long burstCapacity,
      long quotaLimit,
      long quotaWindowSeconds,
      EnforcementMode enforcementMode,
      long requestCost,
      int priority,
      boolean enabled,
      Instant effectiveFrom) {}

  public record UpdatePolicyCommand(
      UUID routeId,
      String name,
      double requestsPerSecond,
      long burstCapacity,
      long quotaLimit,
      long quotaWindowSeconds,
      EnforcementMode enforcementMode,
      long requestCost,
      int priority,
      boolean enabled,
      Instant effectiveFrom,
      long expectedVersion) {}

  @Transactional
  public PolicyDto createPolicy(
      CreatePolicyCommand cmd, String actorId, String traceId, String requestId) {
    if (!tenantRepository.existsById(cmd.tenantId())) {
      throw new ResourceNotFoundException("Tenant not found: " + cmd.tenantId());
    }
    validateRouteOwnership(cmd.tenantId(), cmd.routeId());
    validateParameters(
        cmd.name(),
        cmd.requestsPerSecond(),
        cmd.burstCapacity(),
        cmd.quotaLimit(),
        cmd.quotaWindowSeconds(),
        cmd.enforcementMode(),
        cmd.requestCost());

    String cleanName = cmd.name().trim();
    if (policyRepository.existsByTenantIdAndNameIgnoreCaseAndDeletedFalse(
        cmd.tenantId(), cleanName)) {
      throw new ConflictException("Policy with name '" + cleanName + "' already exists for tenant");
    }

    UUID id = UUID.randomUUID();
    if (cmd.enabled()) {
      assertNoPrecedenceConflict(cmd.tenantId(), cmd.routeId(), cmd.priority(), id);
    }

    Instant now = clock.now();
    Instant effective = cmd.effectiveFrom() != null ? cmd.effectiveFrom() : now;
    PolicyEntity saved =
        policyRepository.saveAndFlush(
            new PolicyEntity(
                id,
                cmd.tenantId(),
                cmd.routeId(),
                cleanName,
                cmd.requestsPerSecond(),
                cmd.burstCapacity(),
                cmd.quotaLimit(),
                cmd.quotaWindowSeconds(),
                cmd.enforcementMode(),
                cmd.requestCost(),
                cmd.priority(),
                cmd.enabled(),
                effective,
                now));
    PolicyDto dto = toDto(saved);
    recordVersionAndOutbox(dto, "CREATED", actorId, false);
    auditLog.record(
        new AuditLogPort.AuditEntry(
            dto.tenantId(),
            actorId,
            "ADMIN",
            "POLICY_CREATE",
            "POLICY",
            dto.id().toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of(
                "name",
                dto.name(),
                "mode",
                dto.enforcementMode().name(),
                "quotaLimit",
                dto.quotaLimit())));
    return dto;
  }

  @Transactional(readOnly = true)
  public PolicyDto getPolicy(UUID tenantId, UUID policyId) {
    PolicyEntity entity =
        policyRepository
            .findById(policyId)
            .filter(p -> p.getTenantId().equals(tenantId) && !p.isDeleted())
            .orElseThrow(() -> new ResourceNotFoundException("Policy not found: " + policyId));
    return toDto(entity);
  }

  @Transactional(readOnly = true)
  public List<PolicyDto> listPoliciesByTenant(UUID tenantId) {
    return policyRepository
        .findAllByTenantIdAndDeletedFalseOrderByPriorityAscCreatedAtAsc(tenantId)
        .stream()
        .map(PolicyService::toDto)
        .toList();
  }

  @Transactional(readOnly = true)
  public List<PolicyVersionDto> listPolicyVersions(UUID tenantId, UUID policyId) {
    getPolicy(tenantId, policyId);
    return policyVersionRepository.findAllByPolicyIdOrderByVersionDesc(policyId).stream()
        .map(
            v ->
                new PolicyVersionDto(
                    v.getId(),
                    v.getPolicyId(),
                    v.getTenantId(),
                    v.getRouteId(),
                    v.getVersion(),
                    v.getSnapshotJson(),
                    v.getChangeType(),
                    v.getChangedBy(),
                    v.getEffectiveFrom(),
                    v.getCreatedAt()))
        .toList();
  }

  @Transactional
  public PolicyDto updatePolicy(
      UUID tenantId,
      UUID policyId,
      UpdatePolicyCommand cmd,
      String actorId,
      String traceId,
      String requestId) {
    PolicyEntity entity =
        policyRepository
            .findById(policyId)
            .filter(p -> p.getTenantId().equals(tenantId) && !p.isDeleted())
            .orElseThrow(() -> new ResourceNotFoundException("Policy not found: " + policyId));
    if (entity.getVersion() != cmd.expectedVersion()) {
      throw new ConflictException(
          "Policy optimistic lock conflict: expected version "
              + cmd.expectedVersion()
              + " but current version is "
              + entity.getVersion());
    }
    validateRouteOwnership(tenantId, cmd.routeId());
    validateParameters(
        cmd.name(),
        cmd.requestsPerSecond(),
        cmd.burstCapacity(),
        cmd.quotaLimit(),
        cmd.quotaWindowSeconds(),
        cmd.enforcementMode(),
        cmd.requestCost());
    if (cmd.enabled()) {
      assertNoPrecedenceConflict(tenantId, cmd.routeId(), cmd.priority(), policyId);
    }

    Instant now = clock.now();
    entity.setRouteId(cmd.routeId());
    entity.setName(cmd.name().trim());
    entity.setRequestsPerSecond(cmd.requestsPerSecond());
    entity.setBurstCapacity(cmd.burstCapacity());
    entity.setQuotaLimit(cmd.quotaLimit());
    entity.setQuotaWindowSeconds(cmd.quotaWindowSeconds());
    entity.setEnforcementMode(cmd.enforcementMode());
    entity.setRequestCost(cmd.requestCost());
    entity.setPriority(cmd.priority());
    entity.setEnabled(cmd.enabled());
    entity.setEffectiveFrom(cmd.effectiveFrom() != null ? cmd.effectiveFrom() : now);
    entity.setUpdatedAt(now);

    PolicyEntity saved = policyRepository.saveAndFlush(entity);
    PolicyDto dto = toDto(saved);
    recordVersionAndOutbox(dto, cmd.enabled() ? "UPDATED" : "DISABLED", actorId, false);
    auditLog.record(
        new AuditLogPort.AuditEntry(
            tenantId,
            actorId,
            "ADMIN",
            "POLICY_UPDATE",
            "POLICY",
            policyId.toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of(
                "version",
                dto.version(),
                "quotaLimit",
                dto.quotaLimit(),
                "mode",
                dto.enforcementMode().name())));
    return dto;
  }

  @Transactional
  public void deletePolicy(
      UUID tenantId,
      UUID policyId,
      long expectedVersion,
      String actorId,
      String traceId,
      String requestId) {
    PolicyEntity entity =
        policyRepository
            .findById(policyId)
            .filter(p -> p.getTenantId().equals(tenantId) && !p.isDeleted())
            .orElseThrow(() -> new ResourceNotFoundException("Policy not found: " + policyId));
    if (entity.getVersion() != expectedVersion) {
      throw new ConflictException(
          "Policy optimistic lock conflict: expected version "
              + expectedVersion
              + " but current version is "
              + entity.getVersion());
    }
    entity.setEnabled(false);
    entity.setDeleted(true);
    entity.setRouteId(null);
    entity.setUpdatedAt(clock.now());
    PolicyEntity saved = policyRepository.saveAndFlush(entity);
    PolicyDto dto = toDto(saved);
    recordVersionAndOutbox(dto, "DELETED", actorId, true);
    auditLog.record(
        new AuditLogPort.AuditEntry(
            tenantId,
            actorId,
            "ADMIN",
            "POLICY_DELETE",
            "POLICY",
            policyId.toString(),
            "SUCCESS",
            traceId,
            requestId,
            null,
            Map.of("version", dto.version())));
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<PolicyView> findPolicy(UUID policyId) {
    return policyRepository
        .findById(policyId)
        .filter(p -> !p.isDeleted())
        .map(
            p ->
                new PolicyView(
                    p.getId(),
                    p.getTenantId(),
                    p.getRouteId(),
                    p.getName(),
                    p.getRequestsPerSecond(),
                    p.getBurstCapacity(),
                    p.getQuotaLimit(),
                    p.getQuotaWindowSeconds(),
                    p.getEnforcementMode(),
                    p.getRequestCost(),
                    p.getPriority(),
                    p.isEnabled(),
                    p.isDeleted(),
                    p.getVersion(),
                    p.getEffectiveFrom()));
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<TenantStatus> findTenantStatus(UUID tenantId) {
    return tenantRepository.findById(tenantId).map(t -> t.getStatus());
  }

  private void validateRouteOwnership(UUID tenantId, UUID routeId) {
    if (routeId == null) {
      return;
    }
    boolean belongs =
        routeRepository.findById(routeId).map(r -> r.getTenantId().equals(tenantId)).orElse(false);
    if (!belongs) {
      throw new ValidationException("Route " + routeId + " does not belong to tenant " + tenantId);
    }
  }

  private void assertNoPrecedenceConflict(
      UUID tenantId, UUID routeId, int priority, UUID excludePolicyId) {
    boolean conflict =
        routeId == null
            ? policyRepository
                .existsByTenantIdAndRouteIdIsNullAndPriorityAndEnabledTrueAndDeletedFalseAndIdNot(
                    tenantId, priority, excludePolicyId)
            : policyRepository
                .existsByTenantIdAndRouteIdAndPriorityAndEnabledTrueAndDeletedFalseAndIdNot(
                    tenantId, routeId, priority, excludePolicyId);
    if (conflict) {
      throw new ConflictException(
          "Ambiguous policy precedence: an active policy already exists at priority "
              + priority
              + " for this route scope");
    }
  }

  private static void validateParameters(
      String name,
      double requestsPerSecond,
      long burstCapacity,
      long quotaLimit,
      long quotaWindowSeconds,
      EnforcementMode mode,
      long requestCost) {
    if (name == null || name.isBlank() || name.trim().length() > 160) {
      throw new ValidationException("Policy name must be 1..160 characters");
    }
    if (Double.isNaN(requestsPerSecond) || requestsPerSecond <= 0) {
      throw new ValidationException("requestsPerSecond must be > 0");
    }
    if (burstCapacity <= 0) {
      throw new ValidationException("burstCapacity must be > 0");
    }
    if (quotaLimit < 0) {
      throw new ValidationException("quotaLimit must be >= 0");
    }
    if (quotaWindowSeconds < 1) {
      throw new ValidationException("quotaWindowSeconds must be >= 1");
    }
    if (mode == null) {
      throw new ValidationException("enforcementMode is required");
    }
    if (requestCost < 1) {
      throw new ValidationException("requestCost must be >= 1");
    }
    if (requestCost > burstCapacity) {
      throw new ValidationException("requestCost must not exceed burstCapacity");
    }
  }

  private void recordVersionAndOutbox(
      PolicyDto dto, String changeType, String actorId, boolean deleted) {
    String json;
    try {
      json = objectMapper.writeValueAsString(dto);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed to serialize policy snapshot", ex);
    }
    policyVersionRepository.save(
        new PolicyVersionEntity(
            UUID.randomUUID(),
            dto.id(),
            dto.tenantId(),
            dto.routeId(),
            dto.version(),
            json,
            changeType,
            actorId != null ? actorId : "system",
            dto.effectiveFrom(),
            clock.now()));
    outboxPublisher.enqueue(
        deleted ? "POLICY_DELETED" : "POLICY_UPSERTED",
        "POLICY",
        dto.id().toString(),
        dto.tenantId(),
        Map.of("policy", dto, "deleted", deleted));
  }

  static PolicyDto toDto(PolicyEntity p) {
    return new PolicyDto(
        p.getId(),
        p.getTenantId(),
        p.getRouteId(),
        p.getName(),
        p.getRequestsPerSecond(),
        p.getBurstCapacity(),
        p.getQuotaLimit(),
        p.getQuotaWindowSeconds(),
        p.getEnforcementMode(),
        p.getRequestCost(),
        p.getPriority(),
        p.isEnabled(),
        p.isDeleted(),
        p.getVersion(),
        p.getEffectiveFrom(),
        p.getCreatedAt(),
        p.getUpdatedAt());
  }
}
