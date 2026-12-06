package com.sentinel.arbiter.app.security;

import com.sentinel.arbiter.rbacabac.RbacAbacService.PrincipalContext;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;

/** Extracts verified principal identity, roles, and tenant scope from Spring Security auth. */
@Component
public class PrincipalContextResolver {

  public PrincipalContext resolve(Authentication auth, Map<String, String> requestAttrs) {
    if (auth == null || !auth.isAuthenticated()) {
      return null;
    }

    Set<String> roles = new HashSet<>();
    for (GrantedAuthority ga : auth.getAuthorities()) {
      String a = ga.getAuthority();
      if (a.startsWith("ROLE_")) {
        roles.add(a.substring("ROLE_".length()));
      } else {
        roles.add(a);
      }
    }

    UUID tokenTenant = null;
    String principalId = auth.getName();

    if (auth instanceof JwtAuthenticationToken jwtAuth) {
      var jwt = jwtAuth.getToken();
      String tenantClaim = jwt.getClaimAsString("tenant_id");
      if (tenantClaim != null && !tenantClaim.isBlank()) {
        try {
          tokenTenant = UUID.fromString(tenantClaim);
        } catch (IllegalArgumentException ignored) {
          tokenTenant = null;
        }
      }
      List<String> claimRoles = jwt.getClaimAsStringList("roles");
      if (claimRoles != null) {
        roles.addAll(claimRoles);
      }
      String clientClaim = jwt.getClaimAsString("client_id");
      if (clientClaim != null && !clientClaim.isBlank()) {
        principalId = clientClaim;
      }
    }

    return new PrincipalContext(
        principalId,
        Set.copyOf(roles),
        tokenTenant,
        requestAttrs != null ? requestAttrs : Map.of());
  }
}
