package com.sentinel.arbiter.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sentinel.arbiter.app.config.SecurityConfig;
import com.sentinel.arbiter.app.config.SecurityStartupValidator;
import com.sentinel.arbiter.app.config.SentinelProperties;
import com.sentinel.arbiter.app.config.SentinelProperties.GrpcProperties;
import com.sentinel.arbiter.app.config.SentinelProperties.GrpcProperties.TlsProperties;
import com.sentinel.arbiter.app.config.SentinelProperties.RetentionProperties;
import com.sentinel.arbiter.app.config.SentinelProperties.SecurityProperties;
import com.sentinel.arbiter.app.grpc.GatewayAuthServerInterceptor;
import com.sentinel.arbiter.app.grpc.LeaseGrpcService;
import com.sentinel.arbiter.leasemanager.LeaseManagerService;
import com.sentinel.proto.v1.LeaseServiceGrpc;
import com.sentinel.proto.v1.RegisterGatewayRequest;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;

class ArbiterDefectRegressionTest {

  @TempDir Path certTempDir;

  @Test
  void defect18ProductionStartupValidatorRejectsInsecureDefaults() throws Exception {
    MockEnvironment prodEnv = new MockEnvironment(); // no dev/test active profiles
    Path cPath = Files.writeString(certTempDir.resolve("tls.crt"), "dummy");
    Path kPath = Files.writeString(certTempDir.resolve("tls.key"), "dummy");
    if (Files.getFileAttributeView(kPath, PosixFileAttributeView.class) != null) {
      Files.setPosixFilePermissions(
          kPath, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
    }
    Path caPath = Files.writeString(certTempDir.resolve("ca.crt"), "dummy");

    SentinelProperties insecureTls =
        new SentinelProperties(
            new GrpcProperties(9090, false, "", new TlsProperties(false, "", "", "")),
            new SecurityProperties(
                "https://arbiter.sentinel.local",
                10,
                "sentinel-admin",
                "strong-prod-password-1234",
                List.of("upstream"),
                false),
            new RetentionProperties(30, "./data/archives"));
    assertThrows(
        IllegalStateException.class,
        () -> new SecurityStartupValidator(insecureTls, prodEnv).validateConfiguration());

    SentinelProperties devAdminPassInProd =
        new SentinelProperties(
            new GrpcProperties(
                9090,
                false,
                "",
                new TlsProperties(true, cPath.toString(), kPath.toString(), caPath.toString())),
            new SecurityProperties(
                "https://arbiter.sentinel.local",
                10,
                "sentinel-admin",
                "dev-only-admin-secret",
                List.of("upstream"),
                false),
            new RetentionProperties(30, "./data/archives"));
    assertThrows(
        IllegalStateException.class,
        () -> new SecurityStartupValidator(devAdminPassInProd, prodEnv).validateConfiguration());

    SentinelProperties httpIssuerInProd =
        new SentinelProperties(
            new GrpcProperties(
                9090,
                false,
                "",
                new TlsProperties(true, cPath.toString(), kPath.toString(), caPath.toString())),
            new SecurityProperties(
                "http://arbiter.sentinel.local",
                10,
                "sentinel-admin",
                "strong-prod-password-1234",
                List.of("upstream"),
                false),
            new RetentionProperties(30, "./data/archives"));
    assertThrows(
        IllegalStateException.class,
        () -> new SecurityStartupValidator(httpIssuerInProd, prodEnv).validateConfiguration());

    SentinelProperties missingCertFile =
        new SentinelProperties(
            new GrpcProperties(
                9090,
                false,
                "",
                new TlsProperties(
                    true,
                    certTempDir.resolve("missing.crt").toString(),
                    kPath.toString(),
                    caPath.toString())),
            new SecurityProperties(
                "https://arbiter.sentinel.local",
                10,
                "sentinel-admin",
                "strong-prod-password-1234",
                List.of("upstream"),
                false,
                "prometheus-scraper",
                "strong-metrics-pass-1234"),
            new RetentionProperties(30, "./data/archives"));
    assertThrows(
        IllegalStateException.class,
        () -> new SecurityStartupValidator(missingCertFile, prodEnv).validateConfiguration());

    SentinelProperties missingMetricsPass =
        new SentinelProperties(
            new GrpcProperties(
                9090,
                false,
                "",
                new TlsProperties(true, cPath.toString(), kPath.toString(), caPath.toString())),
            new SecurityProperties(
                "https://arbiter.sentinel.local",
                10,
                "sentinel-admin",
                "strong-prod-password-1234",
                List.of("upstream"),
                false,
                "prometheus-scraper",
                ""),
            new RetentionProperties(30, "./data/archives"));
    assertThrows(
        IllegalStateException.class,
        () -> new SecurityStartupValidator(missingMetricsPass, prodEnv).validateConfiguration());

    SentinelProperties validProd =
        new SentinelProperties(
            new GrpcProperties(
                9090,
                false,
                "",
                new TlsProperties(true, cPath.toString(), kPath.toString(), caPath.toString())),
            new SecurityProperties(
                "https://arbiter.sentinel.local",
                10,
                "sentinel-admin",
                "strong-prod-password-1234",
                List.of("upstream"),
                false,
                "prometheus-scraper",
                "strong-metrics-pass-1234"),
            new RetentionProperties(30, "./data/archives"));
    new SecurityStartupValidator(validProd, prodEnv).validateConfiguration();

    // Verify private-key POSIX permission guard rejects world/group-write modes while allowing
    // 0400/0440.
    if (Files.getFileAttributeView(kPath, PosixFileAttributeView.class) != null) {
      Files.setPosixFilePermissions(
          kPath,
          Set.of(
              PosixFilePermission.OWNER_READ,
              PosixFilePermission.OWNER_WRITE,
              PosixFilePermission.OTHERS_READ));
      assertThrows(
          IllegalStateException.class,
          () -> new SecurityStartupValidator(validProd, prodEnv).validateConfiguration());
      Files.setPosixFilePermissions(kPath, Set.of(PosixFilePermission.OWNER_READ));
    }
    SecurityStartupValidator.validatePosixKeyPermissions(
        kPath, Set.of(PosixFilePermission.OWNER_READ));
    SecurityStartupValidator.validatePosixKeyPermissions(
        kPath, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.GROUP_READ));
    assertThrows(
        IllegalStateException.class,
        () ->
            SecurityStartupValidator.validatePosixKeyPermissions(
                kPath, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OTHERS_READ)));
    assertThrows(
        IllegalStateException.class,
        () ->
            SecurityStartupValidator.validatePosixKeyPermissions(
                kPath, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.GROUP_WRITE)));

    // Verify dedicated Prometheus metrics user receives METRICS_SCRAPER authority cleanly.
    var uds = new SecurityConfig().userDetailsService(validProd, new BCryptPasswordEncoder());
    assertEquals(
        "ROLE_METRICS_SCRAPER",
        uds.loadUserByUsername("prometheus-scraper")
            .getAuthorities()
            .iterator()
            .next()
            .getAuthority());

    // Dev profile explicitly permits dev settings
    MockEnvironment devEnv = new MockEnvironment();
    devEnv.setActiveProfiles("dev");
    new SecurityStartupValidator(insecureTls, devEnv).validateConfiguration();
  }

  @Test
  void defect17GrpcAuthInterceptorBlocksUnauthenticatedAndSpoofedGateways() throws Exception {
    SentinelProperties props =
        new SentinelProperties(
            new GrpcProperties(9090, true, "gw-secret-123", new TlsProperties(false, "", "", "")),
            new SecurityProperties(
                "https://arbiter.sentinel.local",
                10,
                "sentinel-admin",
                "strong-prod-password-1234",
                List.of("upstream"),
                false),
            new RetentionProperties(30, "./data/archives"));

    LeaseManagerService leaseManager = mock(LeaseManagerService.class);
    when(leaseManager.registerGateway("gw-1", 1L, "gw-1:8081", "", "1.0"))
        .thenReturn(new LeaseManagerService.RegisterResult(true, 0L, Instant.now()));

    String serverName = InProcessServerBuilder.generateName();
    Server server =
        InProcessServerBuilder.forName(serverName)
            .directExecutor()
            .addService(
                ServerInterceptors.intercept(
                    new LeaseGrpcService(leaseManager), new GatewayAuthServerInterceptor(props)))
            .build()
            .start();

    var channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
    try {
      var unauthStub = LeaseServiceGrpc.newBlockingStub(channel);
      StatusRuntimeException unauthEx =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauthStub.registerGateway(
                      RegisterGatewayRequest.newBuilder()
                          .setGatewayId("gw-1")
                          .setNodeEpoch(1L)
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, unauthEx.getStatus().getCode());

      // Authenticated as gw-1, attempting to spoof gw-2 -> PERMISSION_DENIED
      Metadata gw1Meta = new Metadata();
      gw1Meta.put(GatewayAuthServerInterceptor.GATEWAY_ID_HEADER, "gw-1");
      gw1Meta.put(GatewayAuthServerInterceptor.GATEWAY_SECRET_HEADER, "gw-secret-123");
      var gw1Stub =
          LeaseServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(gw1Meta));

      StatusRuntimeException spoofEx =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  gw1Stub.registerGateway(
                      RegisterGatewayRequest.newBuilder()
                          .setGatewayId("gw-2")
                          .setNodeEpoch(1L)
                          .build()));
      assertEquals(Status.Code.PERMISSION_DENIED, spoofEx.getStatus().getCode());

      // Matching gw-1 identity succeeds
      var ok =
          gw1Stub.registerGateway(
              RegisterGatewayRequest.newBuilder()
                  .setGatewayId("gw-1")
                  .setNodeEpoch(1L)
                  .setAdvertiseAddr("gw-1:8081")
                  .setVersion("1.0")
                  .build());
      assertEquals(true, ok.getRegistered());
    } finally {
      channel.shutdownNow();
      server.shutdownNow();
    }
  }
}
