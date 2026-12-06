package com.sentinel.arbiter.rbacabac;

import com.nimbusds.jose.jwk.JWK;
import com.nimbusds.jose.jwk.JWKSelector;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.proc.SecurityContext;
import com.sentinel.arbiter.common.time.TimeProvider;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * PostgreSQL-backed RSA-2048 JWK manager supporting key persistence across restarts and online key
 * rotation without invalidating active unexpired tokens immediately.
 */
@Service
public class JwtSigningKeyService implements JWKSource<SecurityContext> {

  private final JdbcTemplate jdbc;
  private final TimeProvider clock;

  public JwtSigningKeyService(JdbcTemplate jdbc, TimeProvider clock) {
    this.jdbc = jdbc;
    this.clock = clock;
  }

  @Override
  @Transactional
  public List<JWK> get(JWKSelector jwkSelector, SecurityContext context) {
    ensureActiveKeyExists();
    List<JWK> keys = loadAllVerificationKeys();
    return jwkSelector.select(new JWKSet(keys));
  }

  @Transactional
  public synchronized String ensureActiveKeyExists() {
    List<String> active =
        jdbc.query(
            "SELECT key_id FROM signing_keys WHERE active = TRUE ORDER BY created_at DESC LIMIT 1",
            (rs, i) -> rs.getString(1));
    if (!active.isEmpty()) {
      return active.getFirst();
    }
    return generateAndStoreKey();
  }

  @Transactional
  public synchronized String rotateKey() {
    Instant now = clock.now();
    jdbc.update(
        "UPDATE signing_keys SET active = FALSE, retired_at = ? WHERE active = TRUE",
        Timestamp.from(now));
    return generateAndStoreKey();
  }

  private String generateAndStoreKey() {
    try {
      KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
      gen.initialize(2048);
      KeyPair kp = gen.generateKeyPair();
      String keyId = "sentinel-k-" + UUID.randomUUID().toString().substring(0, 8);
      String pubPem = encodePem("PUBLIC KEY", kp.getPublic().getEncoded());
      String privPem = encodePem("PRIVATE KEY", kp.getPrivate().getEncoded());
      jdbc.update(
          """
          INSERT INTO signing_keys (key_id, algorithm, public_key_pem, private_key_pem, active, created_at)
          VALUES (?, 'RS256', ?, ?, TRUE, ?)
          """,
          keyId,
          pubPem,
          privPem,
          Timestamp.from(clock.now()));
      return keyId;
    } catch (Exception ex) {
      throw new IllegalStateException("Failed to generate RSA signing key", ex);
    }
  }

  private List<JWK> loadAllVerificationKeys() {
    Instant retentionCutoff = clock.now().minusSeconds(86400);
    return jdbc.query(
        """
        SELECT key_id, public_key_pem, private_key_pem, active
        FROM signing_keys
        WHERE active = TRUE OR retired_at >= ?
        ORDER BY active DESC, created_at DESC
        """,
        (rs, i) -> {
          String keyId = rs.getString("key_id");
          RSAPublicKey pub = decodePublic(rs.getString("public_key_pem"));
          boolean active = rs.getBoolean("active");
          RSAKey.Builder builder = new RSAKey.Builder(pub).keyID(keyId);
          if (active) {
            builder.privateKey(decodePrivate(rs.getString("private_key_pem")));
          }
          return (JWK) builder.build();
        },
        Timestamp.from(retentionCutoff));
  }

  private static String encodePem(String header, byte[] der) {
    return "-----BEGIN "
        + header
        + "-----\n"
        + Base64.getMimeEncoder(64, "\n".getBytes()).encodeToString(der)
        + "\n-----END "
        + header
        + "-----";
  }

  private static RSAPublicKey decodePublic(String pem) {
    try {
      byte[] der = decodePemBody(pem, "PUBLIC KEY");
      return (RSAPublicKey)
          KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
    } catch (Exception ex) {
      throw new IllegalStateException("Invalid RSA public key PEM", ex);
    }
  }

  private static RSAPrivateKey decodePrivate(String pem) {
    try {
      byte[] der = decodePemBody(pem, "PRIVATE KEY");
      return (RSAPrivateKey)
          KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(der));
    } catch (Exception ex) {
      throw new IllegalStateException("Invalid RSA private key PEM", ex);
    }
  }

  private static byte[] decodePemBody(String pem, String label) {
    String clean =
        pem.replace("-----BEGIN " + label + "-----", "")
            .replace("-----END " + label + "-----", "")
            .replaceAll("\\s+", "");
    return Base64.getDecoder().decode(clean);
  }
}
