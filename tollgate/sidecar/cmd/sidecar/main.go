package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sentinel-platform/sentinel/tollgate/gossip"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/auth"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/control"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/enforcer"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/usage"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "probe sidecar readiness over configured HTTP/TLS/mTLS and exit")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	listenAddr := envOr("SIDECAR_ADDR", ":8082")
	gatewayID := envOr("GATEWAY_ID", "tollgate-sidecar-1")
	arbiterGRPC := envOr("ARBITER_GRPC_ADDR", "localhost:9090")
	arbiterJWKS := envOr("ARBITER_JWKS_URL", "http://localhost:8080/oauth2/jwks")
	jwtIssuer := envOr("JWT_ISSUER", "https://arbiter.sentinel.local")
	spoolDir := envOr("USAGE_SPOOL_DIR", "./data/spool-sidecar")
	chunkSize := envInt64("LEASE_CHUNK_SIZE", 100)
	maxStale := envDuration("POLICY_MAX_STALENESS", 5*time.Minute)
	tlsEnabled := strings.EqualFold(os.Getenv("GRPC_TLS_ENABLED"), "true")
	allowDev := strings.EqualFold(os.Getenv("SENTINEL_ENV"), "dev") ||
		strings.EqualFold(os.Getenv("ALLOW_INSECURE_DEV_AUTH"), "true")
	sharedSecret := os.Getenv("ARBITER_GRPC_SHARED_SECRET")
	httpTLSCert := strings.TrimSpace(os.Getenv("HTTP_TLS_CERT_PATH"))
	httpTLSKey := strings.TrimSpace(os.Getenv("HTTP_TLS_KEY_PATH"))
	httpClientCA := strings.TrimSpace(os.Getenv("HTTP_TLS_CLIENT_CA_PATH"))
	jwksCAPath := strings.TrimSpace(envOr("JWKS_TRUST_CA_PATH", os.Getenv("GRPC_TRUST_CA_PATH")))

	if *healthcheck {
		if err := runSidecarHealthcheck(listenAddr, httpTLSCert, httpTLSKey, httpClientCA, jwksCAPath); err != nil {
			logger.Error("sidecar healthcheck failed", "error", err)
			os.Exit(1)
		}
		return
	}

	if !allowDev {
		if !tlsEnabled || strings.TrimSpace(os.Getenv("GRPC_CERT_PATH")) == "" ||
			strings.TrimSpace(os.Getenv("GRPC_KEY_PATH")) == "" || strings.TrimSpace(os.Getenv("GRPC_TRUST_CA_PATH")) == "" {
			logger.Error("production sidecar rejected: mTLS (GRPC_TLS_ENABLED + cert/key/trust CA) required outside dev mode")
			os.Exit(1)
		}
		if err := gossip.ValidatePrivateKeyFile(os.Getenv("GRPC_KEY_PATH")); err != nil {
			logger.Error("production sidecar rejected: insecure gRPC private key", "error", err)
			os.Exit(1)
		}
		isLoopback := strings.HasPrefix(listenAddr, "127.0.0.1:") || strings.HasPrefix(listenAddr, "[::1]:")
		if (httpTLSCert == "" || httpTLSKey == "") && !isLoopback {
			logger.Error("production sidecar rejected: non-loopback listener requires HTTP_TLS_CERT_PATH and HTTP_TLS_KEY_PATH")
			os.Exit(1)
		}
		if httpTLSKey != "" {
			if err := gossip.ValidatePrivateKeyFile(httpTLSKey); err != nil {
				logger.Error("production sidecar rejected: insecure HTTP TLS private key", "error", err)
				os.Exit(1)
			}
		}
	}

	nodeEpoch, err := usage.NextNodeEpoch(spoolDir, gatewayID)
	if err != nil {
		logger.Error("failed to advance durable node epoch", "error", err)
		os.Exit(1)
	}

	cache := policy.NewCache()
	engine := tokenbucket.NewEngine(tokenbucket.WithNodeIdentity(gatewayID, nodeEpoch))
	verifier, err := auth.NewVerifierWithTLS(arbiterJWKS, jwtIssuer, "sentinel-api", jwksCAPath, allowDev)
	if err != nil {
		logger.Error("failed to initialize JWKS verifier", "error", err)
		os.Exit(1)
	}

	ctrlClient, err := control.Dial(control.Config{
		ArbiterAddr:          arbiterGRPC,
		GatewayID:            gatewayID,
		NodeEpoch:            nodeEpoch,
		AdvertiseAddr:        listenAddr,
		Version:              "0.2.0",
		DefaultChunkSize:     chunkSize,
		MaxPolicyStaleness:   maxStale,
		AllowInsecureDevAuth: allowDev,
		SharedSecret:         sharedSecret,
		TLSEnabled:           tlsEnabled,
		CertPath:             os.Getenv("GRPC_CERT_PATH"),
		KeyPath:              os.Getenv("GRPC_KEY_PATH"),
		TrustCAPath:          os.Getenv("GRPC_TRUST_CA_PATH"),
		DisablePrewarm:       strings.EqualFold(os.Getenv("PREWARM_LEASES"), "false"),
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

	_ = verifier.RefreshJWKS(ctx)
	verifier.StartRefreshLoop(ctx, 30*time.Second)
	ctrlClient.Start(ctx)
	go reporter.Run(repCtx)

	enf := enforcer.NewEnforcer(
		verifier,
		cache,
		engine,
		ctrlClient,
		reporter,
		tokenbucket.RealClock{},
		enforcer.WithMaxPolicyStaleness(maxStale),
	)

	reg := prometheus.NewRegistry()
	mux := buildSidecarHandler(enf, cache, reg, maxStale, spool.Healthy)

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	if httpTLSCert != "" && httpTLSKey != "" {
		tlsCfg, tlsErr := gossip.BuildHTTPServerTLS(httpTLSCert, httpTLSKey, httpClientCA)
		if tlsErr != nil {
			logger.Error("failed configuring sidecar HTTP TLS/mTLS", "error", tlsErr)
			os.Exit(1)
		}
		srv.TLSConfig = tlsCfg
	}
	go func() {
		logger.Info("starting tollgate sidecar", "addr", listenAddr, "gatewayId", gatewayID, "nodeEpoch", nodeEpoch, "tls", srv.TLSConfig != nil)
		var serveErr error
		if srv.TLSConfig != nil {
			serveErr = srv.ListenAndServeTLS("", "")
		} else {
			serveErr = srv.ListenAndServe()
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
			logger.Error("sidecar http error", "error", serveErr)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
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

func runSidecarHealthcheck(listenAddr, httpTLSCert, httpTLSKey, httpClientCA, trustCA string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	useTLS := httpTLSCert != "" && httpTLSKey != ""
	var clientCert, clientKey string
	caPath := trustCA
	if httpClientCA != "" {
		if caPath == "" {
			caPath = httpClientCA
		}
		clientCert = httpTLSCert
		clientKey = httpTLSKey
	}
	return gossip.ProbeReadyz(ctx, listenAddr, "8082", useTLS, caPath, clientCert, clientKey)
}

func buildSidecarHandler(enf *enforcer.Enforcer, cache *policy.Cache, reg *prometheus.Registry, maxStale time.Duration, spoolHealthyFn ...func() bool) http.Handler {
	reqTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "sentinel_sidecar_authorize_requests_total",
			Help: "Total sidecar authorization requests processed",
		},
		[]string{"decision", "status"},
	)
	enfLatency := prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "sentinel_sidecar_enforcement_duration_seconds",
			Help:    "Sidecar local enforcement latency in seconds",
			Buckets: []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.005, 0.01},
		},
	)
	if reg != nil {
		reg.MustRegister(reqTotal, enfLatency)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"UP"}`))
	})
	var healthyFn func() bool
	if len(spoolHealthyFn) > 0 {
		healthyFn = spoolHealthyFn[0]
	}
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !cache.HasSynced() || cache.IsStale(time.Now().UTC(), maxStale) || (healthyFn != nil && !healthyFn()) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"NOT_READY"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"READY"}`))
	})
	if reg != nil {
		mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	} else {
		mux.Handle("/metrics", promhttp.Handler())
	}
	mux.HandleFunc("/v1/authorize", func(w http.ResponseWriter, r *http.Request) {
		origMethod := strings.TrimSpace(r.Header.Get("X-Original-Method"))
		if origMethod == "" {
			origMethod = r.URL.Query().Get("method")
		}
		if origMethod == "" {
			origMethod = r.Method
		}
		origPath := strings.TrimSpace(r.Header.Get("X-Original-Uri"))
		if origPath == "" {
			origPath = r.URL.Query().Get("path")
		}
		if origPath == "" {
			origPath = "/"
		}
		out := enf.Authorize(enforcer.RequestInput{
			Method:        origMethod,
			Path:          origPath,
			Authorization: r.Header.Get("Authorization"),
			RequestID:     r.Header.Get("X-Request-ID"),
			TraceID:       r.Header.Get("traceparent"),
		})
		decision := "deny"
		if out.Allowed {
			decision = "allow"
		}
		reqTotal.WithLabelValues(decision, strconv.Itoa(out.StatusCode)).Inc()
		enfLatency.Observe(float64(out.LatencyMicros) / 1_000_000.0)

		enforcer.WriteRateLimitHeaders(w.Header(), out)
		w.Header().Set("Content-Type", "application/json")
		if out.Allowed {
			w.Header().Set("X-Sentinel-Tenant-Id", out.TenantID)
			w.Header().Set("X-Sentinel-Upstream-Url", out.UpstreamURL)
		}
		w.WriteHeader(out.StatusCode)
		_ = json.NewEncoder(w).Encode(out)
	})
	return mux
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
