package com.sentinel.arbiter.rbacabac;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sentinel.arbiter.common.exception.AccessDeniedDomainException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;

class RbacAbacServiceTest {

  @Test
  void crossTenantAccessIsDeniedForTenantScopedToken() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    RbacAbacService service = new RbacAbacService(jdbc);

    UUID tokenTenant = UUID.randomUUID();
    UUID otherTenant = UUID.randomUUID();

    var principal =
        new RbacAbacService.PrincipalContext(
            "client-1", Set.of("TENANT_ADMIN"), tokenTenant, Map.of());

    assertThrows(
        AccessDeniedDomainException.class,
        () -> service.authorize(principal, otherTenant, "policy:write"));
  }

  @Test
  void abacCeilingDeniesExcessiveQuotaEvenWhenRbacAllows() {
    JdbcTemplate jdbc = mock(JdbcTemplate.class);
    RbacAbacService service = new RbacAbacService(jdbc);

    UUID tenantId = UUID.randomUUID();
    when(jdbc.queryForObject(anyString(), eq(Integer.class), eq("user-1"))).thenReturn(0);
    when(jdbc.query(anyString(), any(RowMapper.class), eq("user-1"), eq(tenantId)))
        .thenReturn(List.of("policy:write"));

    // Mock ABAC attribute query returning max_quota_ceiling = 5000
    org.mockito.Mockito.doAnswer(
            inv -> {
              RowCallbackHandler rch = inv.getArgument(1);
              java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
              when(rs.getString("attribute_key")).thenReturn("max_quota_ceiling");
              when(rs.getString("attribute_value")).thenReturn("5000");
              rch.processRow(rs);
              return null;
            })
        .when(jdbc)
        .query(anyString(), any(RowCallbackHandler.class), eq("user-1"), eq(tenantId));

    var deniedCtx =
        new RbacAbacService.PrincipalContext(
            "user-1", Set.of(), tenantId, Map.of("quota_limit", "10000"));
    assertThrows(
        AccessDeniedDomainException.class,
        () -> service.authorize(deniedCtx, tenantId, "policy:write"));

    var allowedCtx =
        new RbacAbacService.PrincipalContext(
            "user-1", Set.of(), tenantId, Map.of("quota_limit", "4000"));
    assertDoesNotThrow(() -> service.authorize(allowedCtx, tenantId, "policy:write"));
  }

  @Test
  void rotationAwareEncoderMatchesCurrentAndGraceSecret() {
    var base = new BCryptPasswordEncoder();
    var wrapper = SentinelRegisteredClientRepository.rotationAwarePasswordEncoder(base);
    String oldHash = base.encode("old-secret");
    String newHash = base.encode("new-secret");
    String combined = newHash + "||PREV||" + oldHash;

    assertTrue(wrapper.matches("new-secret", combined));
    assertTrue(wrapper.matches("old-secret", combined));
    assertFalse(wrapper.matches("wrong-secret", combined));
  }
}
