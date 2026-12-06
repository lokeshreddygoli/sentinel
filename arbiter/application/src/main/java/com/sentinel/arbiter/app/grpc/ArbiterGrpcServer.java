package com.sentinel.arbiter.app.grpc;

import com.sentinel.arbiter.app.config.SentinelProperties;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslProvider;
import io.grpc.protobuf.services.HealthStatusManager;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Embedded gRPC server hosting PolicyDistributionService, LeaseService, and UsageIngestionService
 * with authenticated gateway identity binding and reloadable mTLS certificates.
 */
@Component
public class ArbiterGrpcServer implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(ArbiterGrpcServer.class);

  private final SentinelProperties properties;
  private final PolicyDistributionGrpcService policyService;
  private final LeaseGrpcService leaseService;
  private final UsageIngestionGrpcService usageService;
  private final TraceServerInterceptor traceInterceptor;
  private final GatewayAuthServerInterceptor authInterceptor;

  private Server server;
  private ReloadableTlsProvider tlsProvider;
  private volatile boolean running;

  public ArbiterGrpcServer(
      SentinelProperties properties,
      PolicyDistributionGrpcService policyService,
      LeaseGrpcService leaseService,
      UsageIngestionGrpcService usageService,
      TraceServerInterceptor traceInterceptor,
      GatewayAuthServerInterceptor authInterceptor) {
    this.properties = properties;
    this.policyService = policyService;
    this.leaseService = leaseService;
    this.usageService = usageService;
    this.traceInterceptor = traceInterceptor;
    this.authInterceptor = authInterceptor;
  }

  @Override
  public void start() {
    if (running) {
      return;
    }
    int port = properties.grpc() != null ? properties.grpc().port() : 9090;
    if (port == 0) {
      port = 9090;
    }
    if (port < 0) {
      return;
    }
    try {
      HealthStatusManager health = new HealthStatusManager();
      NettyServerBuilder builder =
          NettyServerBuilder.forPort(port)
              .addService(
                  ServerInterceptors.intercept(policyService, traceInterceptor, authInterceptor))
              .addService(
                  ServerInterceptors.intercept(leaseService, traceInterceptor, authInterceptor))
              .addService(
                  ServerInterceptors.intercept(usageService, traceInterceptor, authInterceptor))
              .addService(health.getHealthService());

      var tls = properties.grpc() != null ? properties.grpc().tls() : null;
      if (tls != null && tls.enabled()) {
        tlsProvider =
            new ReloadableTlsProvider(
                Path.of(tls.certChainPath()),
                Path.of(tls.privateKeyPath()),
                Path.of(tls.trustCaPath()));
        SslContextBuilder sslBuilder =
            GrpcSslContexts.configure(
                    SslContextBuilder.forServer(tlsProvider.keyManager())
                        .trustManager(tlsProvider.trustManager())
                        .clientAuth(ClientAuth.REQUIRE),
                    SslProvider.JDK)
                .protocols("TLSv1.3", "TLSv1.2");
        builder.sslContext(sslBuilder.build());
        log.info("Starting Arbiter gRPC server on port {} with hot-reloadable mTLS", port);
      } else {
        log.warn("Starting Arbiter gRPC server on port {} WITHOUT TLS (dev/test mode only)", port);
      }

      server = builder.build().start();
      running = true;
    } catch (IOException ex) {
      throw new IllegalStateException("Failed to start Arbiter gRPC server on port " + port, ex);
    }
  }

  @Scheduled(fixedDelayString = "${sentinel.grpc.tls.reload-interval-ms:15000}")
  public void reloadTlsCertificatesIfChanged() {
    if (tlsProvider != null && running) {
      tlsProvider.reloadIfChanged();
    }
  }

  @Override
  public void stop() {
    if (server != null) {
      server.shutdown();
      try {
        if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
          server.shutdownNow();
        }
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        server.shutdownNow();
      }
      running = false;
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }
}
