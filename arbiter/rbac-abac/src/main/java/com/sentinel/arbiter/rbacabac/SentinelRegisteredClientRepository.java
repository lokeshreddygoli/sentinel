package com.sentinel.arbiter.rbacabac;

import com.sentinel.arbiter.common.model.ClientStatus;
import com.sentinel.arbiter.common.model.TenantStatus;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.ClientAuthenticationMethod;
import org.springframework.security.oauth2.server.authorization.client.RegisteredClient;
import org.springframework.security.oauth2.server.authorization.client.RegisteredClientRepository;
import org.springframework.security.oauth2.server.authorization.settings.TokenSettings;
import org.springframework.stereotype.Repository;

/**
 * Spring Authorization Server {@link RegisteredClientRepository} backed by PostgreSQL {@code
 * api_clients} and {@code tenants}.
 */
@Repository
public class SentinelRegisteredClientRepository implements RegisteredClientRepository {

  private final JdbcTemplate jdbc;
  private final TokenSettings tokenSettings;

  public SentinelRegisteredClientRepository(JdbcTemplate jdbc, TokenSettings tokenSettings) {
    this.jdbc = jdbc;
    this.tokenSettings = tokenSettings;
  }

  @Override
  public void save(RegisteredClient registeredClient) {
    throw new UnsupportedOperationException("Manage clients through ApiClientService");
  }

  @Override
  public RegisteredClient findById(String id) {
    List<ClientRow> rows =
        jdbc.query(
            """
            SELECT c.id, c.tenant_id, c.client_id, c.client_name, c.client_secret_hash,
                   c.previous_secret_hash, c.previous_secret_expires_at, c.scopes,
                   c.status AS client_status, t.status AS tenant_status
            FROM api_clients c
            JOIN tenants t ON t.id = c.tenant_id
            WHERE c.id::text = ?
            """,
            SentinelRegisteredClientRepository::mapRow,
            id);
    return rows.isEmpty() ? null : toRegisteredClient(rows.getFirst());
  }

  @Override
  public RegisteredClient findByClientId(String clientId) {
    List<ClientRow> rows =
        jdbc.query(
            """
            SELECT c.id, c.tenant_id, c.client_id, c.client_name, c.client_secret_hash,
                   c.previous_secret_hash, c.previous_secret_expires_at, c.scopes,
                   c.status AS client_status, t.status AS tenant_status
            FROM api_clients c
            JOIN tenants t ON t.id = c.tenant_id
            WHERE c.client_id = ?
            """,
            SentinelRegisteredClientRepository::mapRow,
            clientId);
    return rows.isEmpty() ? null : toRegisteredClient(rows.getFirst());
  }

  /** Supports validating client secrets against both current and active-grace rotated secrets. */
  public static PasswordEncoder rotationAwarePasswordEncoder(PasswordEncoder delegate) {
    return new PasswordEncoder() {
      @Override
      public String encode(CharSequence rawPassword) {
        return delegate.encode(rawPassword);
      }

      @Override
      public boolean matches(CharSequence rawPassword, String encodedPassword) {
        if (encodedPassword == null) {
          return false;
        }
        String[] parts = encodedPassword.split("\\|\\|PREV\\|\\|", 2);
        if (delegate.matches(rawPassword, parts[0])) {
          return true;
        }
        return parts.length == 2 && !parts[1].isBlank() && delegate.matches(rawPassword, parts[1]);
      }
    };
  }

  private RegisteredClient toRegisteredClient(ClientRow row) {
    if (row.clientStatus != ClientStatus.ACTIVE || row.tenantStatus != TenantStatus.ACTIVE) {
      return null;
    }
    String combinedHash = row.secretHash;
    if (row.previousSecretHash != null
        && row.previousSecretExpiresAt != null
        && row.previousSecretExpiresAt.isAfter(Instant.now())) {
      combinedHash = row.secretHash + "||PREV||" + row.previousSecretHash;
    }

    RegisteredClient.Builder builder =
        RegisteredClient.withId(row.id)
            .clientId(row.clientId)
            .clientName(row.clientName)
            .clientSecret(combinedHash)
            .clientAuthenticationMethod(ClientAuthenticationMethod.CLIENT_SECRET_BASIC)
            .clientAuthenticationMethod(ClientAuthenticationMethod.CLIENT_SECRET_POST)
            .authorizationGrantType(AuthorizationGrantType.CLIENT_CREDENTIALS)
            .tokenSettings(tokenSettings);

    for (String scope : row.scopes.split("\\s+")) {
      if (!scope.isBlank()) {
        builder.scope(scope.trim());
      }
    }
    builder.scope("tenant:" + row.tenantId);
    return builder.build();
  }

  private record ClientRow(
      String id,
      String tenantId,
      String clientId,
      String clientName,
      String secretHash,
      String previousSecretHash,
      Instant previousSecretExpiresAt,
      String scopes,
      ClientStatus clientStatus,
      TenantStatus tenantStatus) {}

  private static ClientRow mapRow(java.sql.ResultSet rs, int rowNum) throws java.sql.SQLException {
    Timestamp prevExp = rs.getTimestamp("previous_secret_expires_at");
    return new ClientRow(
        rs.getString("id"),
        rs.getString("tenant_id"),
        rs.getString("client_id"),
        rs.getString("client_name"),
        rs.getString("client_secret_hash"),
        rs.getString("previous_secret_hash"),
        prevExp != null ? prevExp.toInstant() : null,
        rs.getString("scopes"),
        ClientStatus.valueOf(rs.getString("client_status")),
        TenantStatus.valueOf(rs.getString("tenant_status")));
  }
}
