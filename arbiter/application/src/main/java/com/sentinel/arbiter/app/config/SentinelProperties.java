package com.sentinel.arbiter.app.config;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

@ConfigurationProperties(prefix = "sentinel")
public record SentinelProperties(
    GrpcProperties grpc, SecurityProperties security, RetentionProperties retention) {

  public record GrpcProperties(
      int port, boolean allowInsecureDevAuth, String sharedSecret, TlsProperties tls) {
    public record TlsProperties(
        boolean enabled, String certChainPath, String privateKeyPath, String trustCaPath) {}
  }

  public record SecurityProperties(
      String issuerUri,
      long tokenTtlMinutes,
      String adminUsername,
      String adminPassword,
      List<String> trustedUpstreamHosts,
      boolean allowPrivateUpstreams,
      String metricsUsername,
      String metricsPassword) {

    @ConstructorBinding
    public SecurityProperties {}

    public SecurityProperties(
        String issuerUri,
        long tokenTtlMinutes,
        String adminUsername,
        String adminPassword,
        List<String> trustedUpstreamHosts,
        boolean allowPrivateUpstreams) {
      this(
          issuerUri,
          tokenTtlMinutes,
          adminUsername,
          adminPassword,
          trustedUpstreamHosts,
          allowPrivateUpstreams,
          "prometheus-scraper",
          "");
    }
  }

  public record RetentionProperties(int retentionDays, String archiveDir) {}
}
