package com.sentinel.arbiter.app.config;

import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.List;
import java.util.Set;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Component;

/**
 * Enforces secure production defaults and private-key permissions when Arbiter starts outside the
 * isolated dev/test profiles.
 */
@Component
public class SecurityStartupValidator {

  private static final Set<String> KNOWN_DEV_SECRETS =
      Set.of(
          "dev-only-admin-secret",
          "sentinel-dev-password",
          "sentinel-dev-gateway-secret",
          "dev-metrics-scrape-secret");

  private final SentinelProperties properties;
  private final Environment environment;

  public SecurityStartupValidator(SentinelProperties properties, Environment environment) {
    this.properties = properties;
    this.environment = environment;
  }

  @PostConstruct
  public void validateConfiguration() {
    boolean isDevOrTest = environment.acceptsProfiles(Profiles.of("dev", "test"));
    if (isDevOrTest) {
      return;
    }

    var grpc = properties.grpc();
    if (grpc == null || grpc.tls() == null || !grpc.tls().enabled()) {
      throw new IllegalStateException(
          "Production startup rejected: sentinel.grpc.tls.enabled must be true outside dev/test profiles");
    }
    if (grpc.allowInsecureDevAuth()) {
      throw new IllegalStateException(
          "Production startup rejected: sentinel.grpc.allow-insecure-dev-auth must be false outside dev/test profiles");
    }

    var sec = properties.security();
    if (sec == null || sec.adminPassword() == null || sec.adminPassword().isBlank()) {
      throw new IllegalStateException(
          "Production startup rejected: SENTINEL_ADMIN_PASSWORD must be provided");
    }
    if (KNOWN_DEV_SECRETS.contains(sec.adminPassword()) || sec.adminPassword().length() < 12) {
      throw new IllegalStateException(
          "Production startup rejected: SENTINEL_ADMIN_PASSWORD must not use development defaults or <12 characters");
    }
    if (sec.metricsPassword() == null || sec.metricsPassword().isBlank()) {
      throw new IllegalStateException(
          "Production startup rejected: SENTINEL_METRICS_PASSWORD must be provided for authenticated Prometheus scraping outside dev/test profiles");
    }
    if (KNOWN_DEV_SECRETS.contains(sec.metricsPassword()) || sec.metricsPassword().length() < 12) {
      throw new IllegalStateException(
          "Production startup rejected: SENTINEL_METRICS_PASSWORD must not use development defaults or <12 characters");
    }
    if (sec.issuerUri() == null || !sec.issuerUri().toLowerCase().startsWith("https://")) {
      throw new IllegalStateException(
          "Production startup rejected: sentinel.security.issuer-uri must use https:// outside dev/test profiles");
    }
    if (sec.allowPrivateUpstreams()) {
      throw new IllegalStateException(
          "Production startup rejected: allow-private-upstreams cannot be enabled globally in production");
    }

    var tls = grpc.tls();
    if (tls.certChainPath() == null
        || tls.certChainPath().isBlank()
        || tls.privateKeyPath() == null
        || tls.privateKeyPath().isBlank()
        || tls.trustCaPath() == null
        || tls.trustCaPath().isBlank()) {
      throw new IllegalStateException(
          "Production startup rejected: mTLS cert-chain-path, private-key-path, and trust-ca-path must be configured");
    }
    for (String p : List.of(tls.certChainPath(), tls.privateKeyPath(), tls.trustCaPath())) {
      if (!Files.isReadable(Path.of(p))) {
        throw new IllegalStateException(
            "Production startup rejected: mTLS credential file missing or unreadable: " + p);
      }
    }
    assertSecurePrivateKeyPermissions(Path.of(tls.privateKeyPath()));

    String sslKey = environment.getProperty("server.ssl.certificate-private-key");
    if (sslKey != null && !sslKey.isBlank()) {
      assertSecurePrivateKeyPermissions(Path.of(sslKey));
    }
  }

  public static void assertSecurePrivateKeyPermissions(Path privateKeyPath) {
    if (!Files.isRegularFile(privateKeyPath) || !Files.isReadable(privateKeyPath)) {
      throw new IllegalStateException(
          "TLS private key missing, not regular file, or unreadable: " + privateKeyPath);
    }
    if (Files.getFileAttributeView(privateKeyPath, PosixFileAttributeView.class) != null) {
      try {
        validatePosixKeyPermissions(privateKeyPath, Files.getPosixFilePermissions(privateKeyPath));
      } catch (IOException ex) {
        throw new IllegalStateException(
            "Unable to verify POSIX permissions for TLS private key: " + privateKeyPath, ex);
      }
    }
  }

  public static void validatePosixKeyPermissions(
      Path privateKeyPath, Set<PosixFilePermission> permissions) {
    if (permissions.contains(PosixFilePermission.OTHERS_READ)
        || permissions.contains(PosixFilePermission.OTHERS_WRITE)
        || permissions.contains(PosixFilePermission.OTHERS_EXECUTE)
        || permissions.contains(PosixFilePermission.GROUP_WRITE)
        || permissions.contains(PosixFilePermission.GROUP_EXECUTE)
        || permissions.contains(PosixFilePermission.OWNER_EXECUTE)) {
      throw new IllegalStateException(
          "Insecure POSIX permissions "
              + permissions
              + " on private key "
              + privateKeyPath
              + " (world, group-write/exec, and owner-exec permissions are forbidden)");
    }
  }
}
