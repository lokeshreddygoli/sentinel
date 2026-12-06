package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	addr := strings.TrimSpace(os.Getenv("UPSTREAM_ADDR"))
	if addr == "" {
		addr = ":8085"
	}

	type upstreamResponse struct {
		Service     string `json:"service"`
		Seq         int64  `json:"seq"`
		Method      string `json:"method"`
		Path        string `json:"path"`
		Query       string `json:"query"`
		TenantID    string `json:"tenantId"`
		RouteID     string `json:"routeId"`
		PolicyID    string `json:"policyId"`
		RequestID   string `json:"requestId"`
		Traceparent string `json:"traceparent"`
		Timestamp   string `json:"timestamp"`
	}

	var count atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"UP","service":"sentinel-upstream"}`))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		seq := count.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		raw, _ := json.Marshal(upstreamResponse{
			Service:     "sentinel-upstream",
			Seq:         seq,
			Method:      r.Method,
			Path:        r.URL.Path,
			Query:       r.URL.RawQuery,
			TenantID:    r.Header.Get("X-Sentinel-Tenant-Id"),
			RouteID:     r.Header.Get("X-Sentinel-Route-Id"),
			PolicyID:    r.Header.Get("X-Sentinel-Policy-Id"),
			RequestID:   r.Header.Get("X-Request-ID"),
			Traceparent: r.Header.Get("traceparent"),
			Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		})
		_, _ = w.Write(raw)
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("starting demo upstream API", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("upstream server error", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
