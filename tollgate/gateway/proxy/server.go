package proxy

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/enforcer"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
)

// Config defines reverse-proxy runtime limits, SSRF allowlists, and observability hooks.
type Config struct {
	MaxBodyBytes         int64
	UpstreamTimeout      time.Duration
	TrustedUpstreamHosts []string
	AllowPrivateUpstream bool
	ActiveBucketsFn      func() int
	SpoolUtilizationFn   func() float64
	SpoolHealthyFn       func() bool
	AlivePeersFn         func() int
}

type proxyContextKey struct{}

type proxyMeta struct {
	target      *url.URL
	reqID       string
	traceparent string
	out         enforcer.Outcome
}

type copyBufferPool struct {
	pool sync.Pool
}

func (p *copyBufferPool) Get() []byte {
	if v := p.pool.Get(); v != nil {
		return *v.(*[]byte)
	}
	b := make([]byte, 32*1024)
	return b
}

func (p *copyBufferPool) Put(b []byte) {
	p.pool.Put(&b)
}

var idCounter atomic.Uint64
var idPrefix = initIDPrefix()

func initIDPrefix() uint64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return binary.LittleEndian.Uint64(b[:])
}

// Server wraps Sentinel's local enforcement and reverse-proxy forwarding.
type Server struct {
	enforcer     *enforcer.Enforcer
	policies     *policy.Cache
	logger       *slog.Logger
	cfg          Config
	trustedHosts map[string]struct{}
	transport    *http.Transport
	reverseProxy *httputil.ReverseProxy
	urlCacheMu   sync.RWMutex
	urlCache     map[string]*url.URL
	metricsMu    sync.Mutex
	reqTotal     *prometheus.CounterVec
	allow200Ctr  prometheus.Counter
	deny429Ctr   prometheus.Counter
	enfLatency   prometheus.Histogram
	registry     *prometheus.Registry
}

// NewServer constructs a reverse proxy server reusing the shared sidecar Enforcer.
func NewServer(enf *enforcer.Enforcer, policies *policy.Cache, cfg Config, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 10 * 1024 * 1024
	}
	if cfg.UpstreamTimeout <= 0 {
		cfg.UpstreamTimeout = 15 * time.Second
	}
	trusted := make(map[string]struct{})
	for _, h := range cfg.TrustedUpstreamHosts {
		clean := strings.ToLower(strings.TrimSpace(h))
		if clean != "" {
			trusted[clean] = struct{}{}
		}
	}
	if len(trusted) == 0 {
		trusted["upstream"] = struct{}{}
		trusted["localhost"] = struct{}{}
		trusted["127.0.0.1"] = struct{}{}
	}

	reg := prometheus.NewRegistry()
	reqTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "sentinel_gateway_requests_total",
			Help: "Total HTTP requests processed by Tollgate gateway",
		},
		[]string{"decision", "status"},
	)
	enfLatency := prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "sentinel_gateway_enforcement_duration_seconds",
			Help:    "Local in-process enforcement decision latency in seconds",
			Buckets: []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.005, 0.01},
		},
	)
	reg.MustRegister(reqTotal, enfLatency)
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sentinel_gateway_policy_synced",
			Help: "1 if Tollgate policy cache has completed initial sync, else 0",
		}, func() float64 {
			if policies != nil && policies.HasSynced() {
				return 1
			}
			return 0
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sentinel_gateway_policy_staleness_seconds",
			Help: "Seconds elapsed since Tollgate received a policy heartbeat, delta, or snapshot",
		}, func() float64 {
			if policies == nil || !policies.HasSynced() {
				return -1
			}
			return time.Since(policies.LastSyncAt()).Seconds()
		}),
	)
	if cfg.ActiveBucketsFn != nil {
		fn := cfg.ActiveBucketsFn
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sentinel_gateway_active_buckets",
			Help: "Number of active tenant/route token buckets cached in Tollgate",
		}, func() float64 { return float64(fn()) }))
	}
	if cfg.SpoolUtilizationFn != nil {
		fn := cfg.SpoolUtilizationFn
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sentinel_gateway_spool_utilization_ratio",
			Help: "Fraction (0-1) of durable usage spool capacity currently occupied",
		}, fn))
	}
	if cfg.SpoolHealthyFn != nil {
		fn := cfg.SpoolHealthyFn
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sentinel_gateway_spool_healthy",
			Help: "1 if the durable usage spool storage is healthy, else 0",
		}, func() float64 {
			if fn() {
				return 1
			}
			return 0
		}))
	}
	if cfg.AlivePeersFn != nil {
		fn := cfg.AlivePeersFn
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sentinel_gateway_gossip_alive_peers",
			Help: "Count of alive SWIM gossip peers visible to this gateway",
		}, func() float64 { return float64(fn()) }))
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   512,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: cfg.UpstreamTimeout,
	}
	srv := &Server{
		enforcer:     enf,
		policies:     policies,
		logger:       logger,
		cfg:          cfg,
		trustedHosts: trusted,
		transport:    transport,
		urlCache:     make(map[string]*url.URL),
		reqTotal:     reqTotal,
		allow200Ctr:  reqTotal.WithLabelValues("allow", "200"),
		deny429Ctr:   reqTotal.WithLabelValues("deny", "429"),
		enfLatency:   enfLatency,
		registry:     reg,
	}
	srv.reverseProxy = &httputil.ReverseProxy{
		Transport:  transport,
		BufferPool: &copyBufferPool{},
		Rewrite: func(pr *httputil.ProxyRequest) {
			meta := pr.In.Context().Value(proxyContextKey{}).(proxyMeta)
			pr.SetURL(meta.target)
			pr.Out.Host = meta.target.Host
			pr.Out.URL.Path = pr.In.URL.Path
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			pr.Out.Header.Set("X-Request-ID", meta.reqID)
			pr.Out.Header.Set("traceparent", meta.traceparent)
			pr.Out.Header.Set("X-Sentinel-Tenant-Id", meta.out.TenantID)
			pr.Out.Header.Set("X-Sentinel-Route-Id", meta.out.RouteID)
			pr.Out.Header.Set("X-Sentinel-Policy-Id", meta.out.PolicyID)
			pr.SetXForwarded()
		},
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, proxyErr error) {
			meta := req.Context().Value(proxyContextKey{}).(proxyMeta)
			srv.logger.Error("upstream proxy failure", "upstream", meta.target.String(), "error", proxyErr, "requestId", meta.reqID)
			writeJSONError(rw, http.StatusBadGateway, "UPSTREAM_UNAVAILABLE", "Upstream API request failed", meta.reqID)
		},
	}
	return srv
}

// Handler returns the main HTTP handler for client traffic plus /healthz, /readyz, and /metrics.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/readyz", s.handleReady)
	mux.Handle("/metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/", s.handleProxy)
	return mux
}

// MetricsHandler returns the standalone health/readiness/Prometheus handler.
func (s *Server) MetricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/readyz", s.handleReady)
	mux.Handle("/metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"UP"}`))
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if !s.policies.HasSynced() || (s.cfg.SpoolHealthyFn != nil && !s.cfg.SpoolHealthyFn()) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"NOT_READY"}`))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"READY"}`))
}

func (s *Server) handleProxy(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)

	reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	if reqID == "" {
		reqID = randomHex(16)
	}
	traceparent := strings.TrimSpace(r.Header.Get("traceparent"))
	if traceparent == "" {
		traceparent = fmt.Sprintf("00-%s-%s-01", randomHex(16), randomHex(8))
	}
	traceID := extractTraceID(traceparent)

	w.Header().Set("X-Request-ID", reqID)
	w.Header().Set("traceparent", traceparent)

	out := s.enforcer.Authorize(enforcer.RequestInput{
		Method:        r.Method,
		Path:          r.URL.Path,
		Authorization: r.Header.Get("Authorization"),
		TraceID:       traceID,
		RequestID:     reqID,
	})
	s.enfLatency.Observe(float64(out.LatencyMicros) / 1_000_000.0)
	enforcer.WriteRateLimitHeaders(w.Header(), out)

	if !out.Allowed {
		if out.StatusCode == http.StatusTooManyRequests {
			s.deny429Ctr.Inc()
		} else {
			s.reqTotal.WithLabelValues("deny", statusCodeStr(out.StatusCode)).Inc()
			s.logger.Info("request denied",
				"status", out.StatusCode,
				"errorCode", out.ErrorCode,
				"method", r.Method,
				"path", r.URL.Path,
				"tenantId", out.TenantID,
				"requestId", reqID,
				"traceId", traceID,
			)
		}
		writeJSONError(w, out.StatusCode, out.ErrorCode, out.Message, reqID)
		return
	}

	target, err := s.validateUpstream(out.UpstreamURL)
	if err != nil {
		s.reqTotal.WithLabelValues("error", "502").Inc()
		s.logger.Warn("blocked unsafe upstream url", "upstreamUrl", out.UpstreamURL, "error", err, "requestId", reqID)
		writeJSONError(w, http.StatusBadGateway, "UNSAFE_UPSTREAM", "Configured upstream target rejected", reqID)
		return
	}

	s.allow200Ctr.Inc()
	ctx := context.WithValue(r.Context(), proxyContextKey{}, proxyMeta{
		target:      target,
		reqID:       reqID,
		traceparent: traceparent,
		out:         out,
	})
	s.reverseProxy.ServeHTTP(w, r.WithContext(ctx))
}

func (s *Server) validateUpstream(raw string) (*url.URL, error) {
	s.urlCacheMu.RLock()
	if cached, ok := s.urlCache[raw]; ok {
		s.urlCacheMu.RUnlock()
		return cached, nil
	}
	s.urlCacheMu.RUnlock()

	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	if u.User != nil {
		return nil, fmt.Errorf("userinfo forbidden in upstream URL")
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return nil, fmt.Errorf("empty upstream host")
	}
	if host == "169.254.169.254" || host == "metadata.google.internal" {
		return nil, fmt.Errorf("metadata endpoint forbidden")
	}
	if _, ok := s.trustedHosts[host]; !ok && !s.cfg.AllowPrivateUpstream {
		return nil, fmt.Errorf("upstream host %q not in allowlist", host)
	}
	if len(raw) <= 1024 {
		s.urlCacheMu.Lock()
		if len(s.urlCache) >= 4096 {
			clear(s.urlCache)
		}
		s.urlCache[raw] = u
		s.urlCacheMu.Unlock()
	}
	return u, nil
}

var errBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 256)
		return &b
	},
}

func writeJSONError(w http.ResponseWriter, status int, code, msg, reqID string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	bp := errBufPool.Get().(*[]byte)
	b := (*bp)[:0]
	b = append(b, `{"errorCode":`...)
	b = strconv.AppendQuote(b, code)
	b = append(b, `,"message":`...)
	b = strconv.AppendQuote(b, msg)
	b = append(b, `,"requestId":`...)
	b = strconv.AppendQuote(b, reqID)
	b = append(b, `,"timestamp":"`...)
	b = time.Now().UTC().AppendFormat(b, time.RFC3339Nano)
	b = append(b, `"}`...)
	_, _ = w.Write(b)
	if cap(b) <= 4096 {
		*bp = b
		errBufPool.Put(bp)
	}
}

func statusCodeStr(code int) string {
	switch code {
	case http.StatusTooManyRequests:
		return "429"
	case http.StatusUnauthorized:
		return "401"
	case http.StatusForbidden:
		return "403"
	case http.StatusNotFound:
		return "404"
	case http.StatusServiceUnavailable:
		return "503"
	default:
		return fmt.Sprintf("%d", code)
	}
}

func extractTraceID(traceparent string) string {
	if len(traceparent) >= 55 && traceparent[2] == '-' && traceparent[35] == '-' {
		return traceparent[3:35]
	}
	return randomHex(16)
}

func randomHex(nBytes int) string {
	seq := idCounter.Add(1)
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], idPrefix^seq)
	binary.LittleEndian.PutUint64(buf[8:16], seq*0x9e3779b97f4a7c15)
	if nBytes <= len(buf) {
		return hex.EncodeToString(buf[:nBytes])
	}
	out := make([]byte, nBytes)
	copy(out, buf[:])
	return hex.EncodeToString(out)
}
