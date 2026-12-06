package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/sentinel-platform/sentinel/tollgate/gateway/proxy"
	"github.com/sentinel-platform/sentinel/tollgate/gossip"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/auth"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/control"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/enforcer"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/usage"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "probe gateway readiness and exit")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	listenAddr := envOr("GATEWAY_ADDR", ":8081")
	metricsAddr := envOr("METRICS_ADDR", ":9100")
	gatewayID := envOr("GATEWAY_ID", "tollgate-1")
	arbiterGRPC := envOr("ARBITER_GRPC_ADDR", "localhost:9090")
	arbiterJWKS := envOr("ARBITER_JWKS_URL", "http://localhost:8080/oauth2/jwks")
	jwtIssuer := envOr("JWT_ISSUER", "https://arbiter.sentinel.local")
	spoolDir := envOr("USAGE_SPOOL_DIR", "./data/spool-gateway")
	chunkSize := envInt64("LEASE_CHUNK_SIZE", 100)
	maxStale := envDuration("POLICY_MAX_STALENESS", 5*time.Minute)
	trustedHosts := splitCSV(envOr("TRUSTED_UPSTREAM_HOSTS", "upstream"))
	tlsEnabled := strings.EqualFold(os.Getenv("GRPC_TLS_ENABLED"), "true")
	allowDev := strings.EqualFold(os.Getenv("SENTINEL_ENV"), "dev") ||
		strings.EqualFold(os.Getenv("ALLOW_INSECURE_DEV_AUTH"), "true")
	sharedSecret := os.Getenv("ARBITER_GRPC_SHARED_SECRET")
	httpTLSCert := strings.TrimSpace(os.Getenv("HTTP_TLS_CERT_PATH"))
	httpTLSKey := strings.TrimSpace(os.Getenv("HTTP_TLS_KEY_PATH"))
	metricsTLSEnabled := strings.EqualFold(os.Getenv("METRICS_TLS_ENABLED"), "true") || (!allowDev && httpTLSCert != "" && httpTLSKey != "")
	metricsClientCA := strings.TrimSpace(envOr("METRICS_TLS_CLIENT_CA_PATH", os.Getenv("GRPC_TRUST_CA_PATH")))
	jwksCAPath := strings.TrimSpace(envOr("JWKS_TRUST_CA_PATH", os.Getenv("GRPC_TRUST_CA_PATH")))
	gossipBind := strings.TrimSpace(os.Getenv("GOSSIP_BIND_ADDR"))
	gossipSecret := os.Getenv("GOSSIP_SECRET_KEY")

	if *healthcheck {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := gossip.ProbeReadyz(ctx, metricsAddr, "9100", metricsTLSEnabled, metricsClientCA, httpTLSCert, httpTLSKey); err != nil {
			logger.Error("gateway healthcheck failed", "error", err)
			os.Exit(1)
		}
		return
	}

	if !allowDev {
		if !tlsEnabled || strings.TrimSpace(os.Getenv("GRPC_CERT_PATH")) == "" ||
			strings.TrimSpace(os.Getenv("GRPC_KEY_PATH")) == "" || strings.TrimSpace(os.Getenv("GRPC_TRUST_CA_PATH")) == "" {
			logger.Error("production startup rejected: mTLS (GRPC_TLS_ENABLED + cert/key/trust CA) required outside dev mode")
			os.Exit(1)
		}
		if err := gossip.ValidatePrivateKeyFile(os.Getenv("GRPC_KEY_PATH")); err != nil {
			logger.Error("production startup rejected: insecure gRPC private key", "error", err)
			os.Exit(1)
		}
		if httpTLSCert == "" || httpTLSKey == "" {
			logger.Error("production startup rejected: HTTP_TLS_CERT_PATH and HTTP_TLS_KEY_PATH required for client-facing gateway outside dev mode")
			os.Exit(1)
		}
		if err := gossip.ValidatePrivateKeyFile(httpTLSKey); err != nil {
			logger.Error("production startup rejected: insecure HTTP TLS private key", "error", err)
			os.Exit(1)
		}
		if gossipBind != "" && strings.TrimSpace(gossipSecret) == "" {
			logger.Error("production startup rejected: GOSSIP_SECRET_KEY required when SWIM gossip is enabled outside dev mode")
			os.Exit(1)
		}
	}

	nodeEpoch, err := usage.NextNodeEpoch(spoolDir, gatewayID)
	if err != nil {
		logger.Error("failed to initialize durable node epoch", "error", err)
		os.Exit(1)
	}

	cache := policy.NewCache()
	engine := tokenbucket.NewEngine(tokenbucket.WithNodeIdentity(gatewayID, nodeEpoch))
	verifier, err := auth.NewVerifierWithTLS(arbiterJWKS, jwtIssuer, "sentinel-api", jwksCAPath, allowDev)
	if err != nil {
		logger.Error("failed to initialize JWKS verifier", "error", err)
		os.Exit(1)
	}

	var peerRPCAdvertise string
	var gossipMgr *gossip.Manager
	if gossipBindAddr := strings.TrimSpace(os.Getenv("GOSSIP_BIND_ADDR")); gossipBindAddr != "" {
		gossipPort := int(envInt64("GOSSIP_BIND_PORT", 7946))
		peerListen := envOr("PEER_RPC_LISTEN_ADDR", ":9092")
		peerRPCAdvertise = envOr("PEER_RPC_ADVERTISE_ADDR", peerListen)
		gossipMgr, err = gossip.Start(gossip.Config{
			GatewayID:            gatewayID,
			NodeEpoch:            nodeEpoch,
			GossipBindAddr:       gossipBindAddr,
			GossipBindPort:       gossipPort,
			GossipAdvertiseAddr:  strings.TrimSpace(os.Getenv("GOSSIP_ADVERTISE_ADDR")),
			GossipAdvertisePort:  int(envInt64("GOSSIP_ADVERTISE_PORT", int64(gossipPort))),
			GossipSeeds:          splitCSV(os.Getenv("GOSSIP_SEEDS")),
			GossipSecret:         gossipSecret,
			Fanout:               int(envInt64("GOSSIP_FANOUT", 3)),
			PeerRPCListenAddr:    peerListen,
			PeerRPCAdvertiseAddr: peerRPCAdvertise,
			LoanTTL:              envDuration("PEER_LOAN_TTL", 10*time.Second),
			ExpiryGrace:          envDuration("PEER_LOAN_GRACE", 2*time.Second),
			DefaultBorrowAmount:  envInt64("PEER_BORROW_CHUNK", 10),
			AllowInsecureDevAuth: allowDev,
			SharedSecret:         sharedSecret,
			TLSEnabled:           tlsEnabled,
			CertPath:             os.Getenv("GRPC_CERT_PATH"),
			KeyPath:              os.Getenv("GRPC_KEY_PATH"),
			TrustCAPath:          os.Getenv("GRPC_TRUST_CA_PATH"),
			Logger:               logger,
		}, engine)
		if err != nil {
			logger.Error("failed to initialize swim gossip/peer loan manager", "error", err)
			os.Exit(1)
		}
	}

	ctrlClient, err := control.Dial(control.Config{
		ArbiterAddr:          arbiterGRPC,
		GatewayID:            gatewayID,
		NodeEpoch:            nodeEpoch,
		AdvertiseAddr:        listenAddr,
		PeerRPCAddr:          peerRPCAdvertise,
		Version:              "0.2.0",
		DefaultChunkSize:     chunkSize,
		MaxPolicyStaleness:   maxStale,
		AllowInsecureDevAuth: allowDev,
		SharedSecret:         sharedSecret,
		TLSEnabled:           tlsEnabled,
		CertPath:             os.Getenv("GRPC_CERT_PATH"),
		KeyPath:              os.Getenv("GRPC_KEY_PATH"),
		TrustCAPath:          os.Getenv("GRPC_TRUST_CA_PATH"),
	}, cache, engine, logger)
	if err != nil {
		logger.Error("failed to initialize control client", "error", err)
		os.Exit(1)
	}
	defer ctrlClient.Close()

	spool, err := usage.NewSpool(spoolDir, gatewayID, nodeEpoch, 64*1024*1024, true)
	if err != nil {
		logger.Error("failed to initialize usage spool", "error", err)
		os.Exit(1)
	}
	spoolClosed := false
	defer func() {
		if !spoolClosed {
			if closeErr := spool.Close(); closeErr != nil {
				logger.Error("failed to close usage spool", "error", closeErr)
			}
		}
	}()
	reporter := usage.NewReporter(spool, ctrlClient, gatewayID, nodeEpoch, 500, 500*time.Millisecond)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	repCtx, repCancel := context.WithCancel(context.Background())
	defer repCancel()

	if err := verifier.RefreshJWKS(ctx); err != nil {
		logger.Warn("initial JWKS fetch failed, background refresh will retry", "error", err)
	}
	verifier.StartRefreshLoop(ctx, 30*time.Second)
	ctrlClient.Start(ctx)
	if gossipMgr != nil {
		gossipMgr.Run(ctx)
	}
	go reporter.Run(repCtx)

	enfOpts := []enforcer.EnforcerOption{enforcer.WithMaxPolicyStaleness(maxStale)}
	if gossipMgr != nil {
		enfOpts = append(enfOpts, enforcer.WithPeerBorrower(gossipMgr))
	}
	enf := enforcer.NewEnforcer(
		verifier,
		cache,
		engine,
		ctrlClient,
		reporter,
		tokenbucket.RealClock{},
		enfOpts...,
	)
	var alivePeersFn func() int
	if gossipMgr != nil {
		alivePeersFn = func() int { return len(gossipMgr.Membership.AlivePeers()) }
	}
	srv := proxy.NewServer(enf, cache, proxy.Config{
		MaxBodyBytes:         10 * 1024 * 1024,
		UpstreamTimeout:      15 * time.Second,
		TrustedUpstreamHosts: trustedHosts,
		AllowPrivateUpstream: strings.EqualFold(os.Getenv("ALLOW_PRIVATE_UPSTREAMS"), "true"),
		ActiveBucketsFn:      engine.ActiveBucketCount,
		SpoolUtilizationFn:   spool.UtilizationRatio,
		SpoolHealthyFn:       spool.Healthy,
		AlivePeersFn:         alivePeersFn,
	}, logger)

	httpSrv := &http.Server{
		Addr:              listenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	if httpTLSCert != "" && httpTLSKey != "" {
		tlsCfg, tlsErr := gossip.BuildHTTPServerTLS(httpTLSCert, httpTLSKey, "")
		if tlsErr != nil {
			logger.Error("failed to configure gateway HTTP TLS", "error", tlsErr)
			os.Exit(1)
		}
		httpSrv.TLSConfig = tlsCfg
	}

	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           srv.MetricsHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	if metricsTLSEnabled {
		if httpTLSCert == "" || httpTLSKey == "" || metricsClientCA == "" {
			logger.Error("metrics TLS enabled but HTTP_TLS_CERT_PATH / HTTP_TLS_KEY_PATH / trust CA missing")
			os.Exit(1)
		}
		metricsTLSCfg, tlsErr := gossip.BuildHTTPServerTLS(httpTLSCert, httpTLSKey, metricsClientCA)
		if tlsErr != nil {
			logger.Error("failed to configure gateway metrics mTLS", "error", tlsErr)
			os.Exit(1)
		}
		metricsSrv.TLSConfig = metricsTLSCfg
	}

	go func() {
		logger.Info("starting tollgate metrics/health server", "addr", metricsAddr, "tls", metricsSrv.TLSConfig != nil)
		var mErr error
		if metricsSrv.TLSConfig != nil {
			mErr = metricsSrv.ListenAndServeTLS("", "")
		} else {
			mErr = metricsSrv.ListenAndServe()
		}
		if mErr != nil && mErr != http.ErrServerClosed {
			logger.Warn("metrics server error", "error", mErr)
		}
	}()

	go func() {
		logger.Info("starting tollgate gateway", "addr", listenAddr, "gatewayId", gatewayID, "nodeEpoch", nodeEpoch, "arbiterGrpc", arbiterGRPC)
		var serveErr error
		if httpSrv.TLSConfig != nil {
			serveErr = httpSrv.ListenAndServeTLS("", "")
		} else {
			serveErr = httpSrv.ListenAndServe()
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
			logger.Error("gateway server error", "error", serveErr)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down tollgate gateway")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	_ = metricsSrv.Shutdown(shutdownCtx)
	if gossipMgr != nil {
		gossipMgr.Shutdown(shutdownCtx)
	}
	ctrlClient.ReleaseAllActiveLeases(shutdownCtx)
	repCancel()
	if flushErr := reporter.WaitFlush(shutdownCtx); flushErr != nil {
		logger.Warn("final usage spool flush incomplete on shutdown; critical records remain durable on disk", "error", flushErr)
	}
	if closeErr := spool.Close(); closeErr != nil {
		logger.Error("failed to close usage spool on shutdown", "error", closeErr)
	}
	spoolClosed = true
}

func envOr(k, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return fallback
}

func envInt64(k string, fallback int64) int64 {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
			return parsed
		}
	}
	return fallback
}

func envDuration(k string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
