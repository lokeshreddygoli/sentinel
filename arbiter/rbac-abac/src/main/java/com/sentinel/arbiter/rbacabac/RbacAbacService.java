package com.sentinel.arbiter.rbacabac;

import com.sentinel.arbiter.common.exception.AccessDeniedDomainException;
import com.sentinel.arbiter.common.exception.ValidationException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Hybrid RBAC + ABAC authorization evaluator.
 *
 * <p>RBAC checks coarse role->permission grants (platform-wide or tenant-scoped). ABAC enforces
 * fine-grained attribute policies layered on top (e.g., max_quota_ceiling, allowed_region).
 */
@Service
public class RbacAbacService {

  private final JdbcTemplate jdbc;

  public RbacAbacService(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  public record PrincipalContext(
      String principalId,
      Set<String> tokenRoles,
      UUID tokenTenantId,
      Map<String, String> requestAttributes) {}

  @Transactional
  public void assignRole(String principalId, UUID tenantId, String roleName) {
    if (principalId == null || principalId.isBlank() || roleName == null || roleName.isBlank()) {
      throw new ValidationException("principalId and roleName are required");
    }
    Integer roleExists =
        jdbc.queryForObject("SELECT COUNT(*) FROM roles WHERE name = ?", Integer.class, roleName);
    if (roleExists == null || roleExists == 0) {
      throw new ValidationException("Unknown role: " + roleName);
    }
    jdbc.update(
        """
        INSERT INTO tenant_role_assignments (id, principal_id, tenant_id, role_name, created_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (principal_id, tenant_id, role_name) DO NOTHING
        """,
        UUID.randomUUID(),
        principalId.trim(),
        tenantId,
        roleName.trim(),
        Timestamp.from(Instant.now()));
  }

  @Transactional
  public void setAttribute(String principalId, UUID tenantId, String key, String value) {
    if (principalId == null || key == null || value == null || key.isBlank()) {
      throw new ValidationException("principalId, key, and value are required");
    }
    jdbc.update(
        """
        INSERT INTO authorization_attributes (id, principal_id, tenant_id, attribute_key, attribute_value, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (principal_id, tenant_id, attribute_key)
        DO UPDATE SET attribute_value = EXCLUDED.attribute_value
        """,
        UUID.randomUUID(),
        principalId.trim(),
        tenantId,
        key.trim(),
        value.trim(),
        Timestamp.from(Instant.now()));
  }

  /**
   * Authorizes a control-plane action against tenant isolation, RBAC permission, and ABAC policy
   * constraints. Throws {@link AccessDeniedDomainException} on any violation.
   */
  @Transactional(readOnly = true)
  public void authorize(
      PrincipalContext principal, UUID targetTenantId, String requiredPermission) {
    if (principal == null || principal.principalId() == null) {
      throw new AccessDeniedDomainException("Unauthenticated principal");
    }

    // 1. Platform admin role bypasses tenant restriction when explicitly granted via token or DB.
    if (hasPlatformAdmin(principal.principalId(), principal.tokenRoles())) {
      enforceAbacConstraints(principal, targetTenantId);
      return;
    }

    // 2. Enforce strict tenant isolation for non-platform principals.
    if (targetTenantId == null) {
      throw new AccessDeniedDomainException(
          "Cross-tenant global operation requires PLATFORM_ADMIN");
    }
    if (principal.tokenTenantId() != null && !principal.tokenTenantId().equals(targetTenantId)) {
      throw new AccessDeniedDomainException("Token tenant_id mismatch: cross-tenant access denied");
    }

    // 3. Evaluate RBAC permissions via DB assignments + token roles.
    List<String> dbPermissions =
        jdbc.query(
            """
            SELECT DISTINCT rp.permission_name
            FROM tenant_role_assignments tra
            JOIN role_permissions rp ON rp.role_name = tra.role_name
            WHERE tra.principal_id = ?
              AND (tra.tenant_id IS NULL OR tra.tenant_id = ?)
            """,
            (rs, i) -> rs.getString(1),
            principal.principalId(),
            targetTenantId);

    boolean granted = dbPermissions.contains(requiredPermission);
    if (!granted && principal.tokenRoles() != null && !principal.tokenRoles().isEmpty()) {
      granted = roleSetHasPermission(principal.tokenRoles(), requiredPermission);
    }
    if (!granted) {
      throw new AccessDeniedDomainException(
          "Missing required RBAC permission: " + requiredPermission);
    }

    // 4. Layer ABAC constraints on top of RBAC.
    enforceAbacConstraints(principal, targetTenantId);
  }

  private void enforceAbacConstraints(PrincipalContext principal, UUID targetTenantId) {
    Map<String, String> attrs = loadAttributes(principal.principalId(), targetTenantId);
    if (attrs.isEmpty() || principal.requestAttributes() == null) {
      return;
    }

    String ceilingRaw = attrs.get("max_quota_ceiling");
    String requestedQuotaRaw = principal.requestAttributes().get("quota_limit");
    if (ceilingRaw != null && requestedQuotaRaw != null) {
      long ceiling = Long.parseLong(ceilingRaw);
      long requested = Long.parseLong(requestedQuotaRaw);
      if (requested > ceiling) {
        throw new AccessDeniedDomainException(
            "ABAC policy denied: requested quota_limit "
                + requested
                + " exceeds max_quota_ceiling "
                + ceiling);
      }
    }

    String allowedRegion = attrs.get("allowed_region");
    String targetRegion = principal.requestAttributes().get("region");
    if (allowedRegion != null
        && targetRegion != null
        && !allowedRegion.equalsIgnoreCase(targetRegion)) {
      throw new AccessDeniedDomainException(
          "ABAC policy denied: region '" + targetRegion + "' not allowed");
    }
  }

  private Map<String, String> loadAttributes(String principalId, UUID tenantId) {
    Map<String, String> merged = new HashMap<>();
    jdbc.query(
        """
        SELECT attribute_key, attribute_value
        FROM authorization_attributes
        WHERE principal_id = ? AND (tenant_id IS NULL OR tenant_id = ?)
        ORDER BY tenant_id NULLS FIRST
        """,
        rs -> {
          merged.put(rs.getString("attribute_key"), rs.getString("attribute_value"));
        },
        principalId,
        tenantId);
    return merged;
  }

  private boolean hasPlatformAdmin(String principalId, Set<String> tokenRoles) {
    if (tokenRoles != null && tokenRoles.contains("PLATFORM_ADMIN")) {
      return true;
    }
    Integer count =
        jdbc.queryForObject(
            """
            SELECT COUNT(*) FROM tenant_role_assignments
            WHERE principal_id = ? AND role_name = 'PLATFORM_ADMIN' AND tenant_id IS NULL
            """,
            Integer.class,
            principalId);
    return count != null && count > 0;
  }

  private boolean roleSetHasPermission(Set<String> roleNames, String permission) {
    for (String role : roleNames) {
      Integer cnt =
          jdbc.queryForObject(
              "SELECT COUNT(*) FROM role_permissions WHERE role_name = ? AND permission_name = ?",
              Integer.class,
              role,
              permission);
      if (cnt != null && cnt > 0) {
        return true;
      }
    }
    return false;
  }
}
