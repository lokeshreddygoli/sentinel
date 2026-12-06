package enforcer

import (
	"math"
	"net/http"
	"strconv"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/auth"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/usage"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

// LeaseTrigger is invoked non-blockingly when a bucket needs initial acquisition or renewal.
type LeaseTrigger interface {
	TriggerEnsureLease(key tokenbucket.BucketKey, routeID string, spec *sentinelv1.PolicySpec)
}

// UsageSink buffers usage events asynchronously without blocking request enforcement.
type UsageSink interface {
	Record(rec usage.EventRecord) error
}

// UsageHealthChecker is an optional interface implemented by durable usage sinks to report
// whether underlying storage is healthy; when false, Enforcer fails closed.
type UsageHealthChecker interface {
	Healthy() bool
}

// RequestInput describes an incoming HTTP request requiring local enforcement.
type RequestInput struct {
	Method        string
	Path          string
	Authorization string
	TraceID       string
	RequestID     string
}

// Outcome represents the local enforcement decision.
type Outcome struct {
	Allowed       bool
	StatusCode    int
	ErrorCode     string
	Message       string
	TenantID      string
	RouteID       string
	PolicyID      string
	LeaseID       string
	UpstreamURL   string
	QuotaLimit    int64
	Remaining     int64
	ResetUnix     int64
	RetryAfterSec int64
	LatencyMicros int64
}

// PeerBorrowTrigger is invoked non-blockingly when local quota is exhausted and peers may lend.
type PeerBorrowTrigger interface {
	TriggerBorrow(key tokenbucket.BucketKey, spec *sentinelv1.PolicySpec)
}

// Enforcer executes Sentinel's hot-path authorization, route matching, token-bucket + quota check,
// bounded policy staleness check, and fail-closed critical usage emission.
type Enforcer struct {
	verifier     *auth.Verifier
	policies     *policy.Cache
	engine       *tokenbucket.Engine
	leases       LeaseTrigger
	peerBorrower PeerBorrowTrigger
	usageSink    UsageSink
	clock        tokenbucket.Clock
	maxStaleness time.Duration
}

type EnforcerOption func(*Enforcer)

func WithMaxPolicyStaleness(d time.Duration) EnforcerOption {
	return func(e *Enforcer) {
		if d > 0 {
			e.maxStaleness = d
		}
	}
}

func WithPeerBorrower(b PeerBorrowTrigger) EnforcerOption {
	return func(e *Enforcer) {
		e.peerBorrower = b
	}
}

func NewEnforcer(
	verifier *auth.Verifier,
	policies *policy.Cache,
	engine *tokenbucket.Engine,
	leases LeaseTrigger,
	usageSink UsageSink,
	clock tokenbucket.Clock,
	opts ...EnforcerOption,
) *Enforcer {
	if clock == nil {
		clock = tokenbucket.RealClock{}
	}
	e := &Enforcer{
		verifier:     verifier,
		policies:     policies,
		engine:       engine,
		leases:       leases,
		usageSink:    usageSink,
		clock:        clock,
		maxStaleness: 5 * time.Minute,
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// Authorize evaluates the incoming request completely in-process.
func (e *Enforcer) Authorize(req RequestInput) Outcome {
	start := time.Now()
	now := e.clock.Now()

	if !e.policies.HasSynced() {
		return Outcome{
			Allowed:       false,
			StatusCode:    http.StatusServiceUnavailable,
			ErrorCode:     "POLICY_NOT_READY",
			Message:       "Tollgate policy cache has not synced with Arbiter yet",
			RetryAfterSec: 1,
		}
	}
	if e.policies.IsStale(now, e.maxStaleness) {
		return Outcome{
			Allowed:       false,
			StatusCode:    http.StatusServiceUnavailable,
			ErrorCode:     "POLICY_STALE",
			Message:       "Cached policy snapshot exceeded maximum allowed staleness without Arbiter sync",
			RetryAfterSec: 2,
		}
	}
	if hc, ok := e.usageSink.(UsageHealthChecker); ok && !hc.Healthy() {
		return Outcome{
			Allowed:       false,
			StatusCode:    http.StatusServiceUnavailable,
			ErrorCode:     "USAGE_PERSISTENCE_FAILED",
			Message:       "Usage spool storage is unhealthy; failing closed",
			RetryAfterSec: 1,
		}
	}

	claims, err := e.verifier.VerifyAuthorizationHeaderAt(req.Authorization, now)
	if err != nil {
		return Outcome{
			Allowed:    false,
			StatusCode: http.StatusUnauthorized,
			ErrorCode:  "UNAUTHORIZED",
			Message:    err.Error(),
		}
	}

	if e.policies.IsRevoked(claims.JTI, claims.ClientID, now) {
		return Outcome{
			Allowed:    false,
			StatusCode: http.StatusUnauthorized,
			ErrorCode:  "TOKEN_REVOKED",
			Message:    "Token or API client has been revoked",
			TenantID:   claims.TenantID,
		}
	}

	exists, active := e.policies.TenantStatus(claims.TenantID)
	if !exists || !active {
		return Outcome{
			Allowed:    false,
			StatusCode: http.StatusForbidden,
			ErrorCode:  "TENANT_INACTIVE",
			Message:    "Tenant does not exist or is suspended",
			TenantID:   claims.TenantID,
		}
	}

	route, matched := e.policies.MatchRoute(claims.TenantID, req.Method, req.Path)
	if !matched {
		return Outcome{
			Allowed:    false,
			StatusCode: http.StatusNotFound,
			ErrorCode:  "ROUTE_NOT_FOUND",
			Message:    "No configured route matches request method and path",
			TenantID:   claims.TenantID,
		}
	}

	pol, hasPolicy := e.policies.ResolvePolicy(claims.TenantID, route.RouteId, now)
	if !hasPolicy {
		return Outcome{
			Allowed:    false,
			StatusCode: http.StatusServiceUnavailable,
			ErrorCode:  "POLICY_UNAVAILABLE",
			Message:    "No active rate-limit policy configured for matched route",
			TenantID:   claims.TenantID,
			RouteID:    route.RouteId,
		}
	}

	cfg := policy.ToRateConfig(pol)
	key := tokenbucket.BucketKey{
		TenantID: claims.TenantID,
		PolicyID: pol.PolicyId,
		RouteID:  pol.RouteId,
	}

	decision := e.engine.Allow(key, cfg, cfg.RequestCost)
	if decision.NeedRenewal && e.leases != nil {
		e.leases.TriggerEnsureLease(key, pol.RouteId, pol)
	}
	if !decision.Allowed && decision.DenyReason == tokenbucket.DenyQuotaExhausted && e.peerBorrower != nil {
		e.peerBorrower.TriggerBorrow(key, pol)
	}

	latencyMicros := time.Since(start).Microseconds()
	if latencyMicros < 0 {
		latencyMicros = 0
	}

	remaining := decision.RemainingQuota
	if decision.RemainingRate < remaining {
		remaining = decision.RemainingRate
	}
	resetUnix := decision.ResetAt.Unix()
	if resetUnix <= 0 {
		resetUnix = now.Add(time.Second).Unix()
	}

	if !decision.Allowed {
		statusCode := http.StatusTooManyRequests
		msg := "Rate limit or global quota exhausted"
		if decision.DenyReason == tokenbucket.DenyCapacityExceeded {
			statusCode = http.StatusServiceUnavailable
			msg = "Gateway quota tracker capacity limit reached"
		}
		retrySec := int64(math.Ceil(decision.RetryAfter.Seconds()))
		if retrySec < 1 {
			retrySec = 1
		}
		if e.usageSink != nil {
			_ = e.usageSink.Record(usage.EventRecord{
				TenantID:      claims.TenantID,
				RouteID:       route.RouteId,
				PolicyID:      pol.PolicyId,
				LeaseID:       decision.LeaseID,
				Cost:          0,
				Allowed:       false,
				StatusCode:    int32(statusCode),
				Critical:      false,
				LatencyMicros: latencyMicros,
				OccurredAt:    now,
				TraceID:       req.TraceID,
				RequestID:     req.RequestID,
			})
		}
		return Outcome{
			Allowed:       false,
			StatusCode:    statusCode,
			ErrorCode:     string(decision.DenyReason),
			Message:       msg,
			TenantID:      claims.TenantID,
			RouteID:       route.RouteId,
			PolicyID:      pol.PolicyId,
			LeaseID:       decision.LeaseID,
			QuotaLimit:    decision.QuotaLimit,
			Remaining:     remaining,
			ResetUnix:     resetUnix,
			RetryAfterSec: retrySec,
			LatencyMicros: latencyMicros,
		}
	}

	// Defect 10 fix: fail closed on ANY critical usage persistence failure (not only ErrSpoolFull).
	if e.usageSink != nil {
		if err := e.usageSink.Record(usage.EventRecord{
			TenantID:      claims.TenantID,
			RouteID:       route.RouteId,
			PolicyID:      pol.PolicyId,
			LeaseID:       decision.LeaseID,
			Cost:          cfg.RequestCost,
			Allowed:       true,
			StatusCode:    http.StatusOK,
			Critical:      true,
			LatencyMicros: latencyMicros,
			OccurredAt:    now,
			TraceID:       req.TraceID,
			RequestID:     req.RequestID,
		}); err != nil {
			return Outcome{
				Allowed:       false,
				StatusCode:    http.StatusServiceUnavailable,
				ErrorCode:     "USAGE_PERSISTENCE_FAILED",
				Message:       "Failed to durably persist critical quota accounting record",
				TenantID:      claims.TenantID,
				RouteID:       route.RouteId,
				PolicyID:      pol.PolicyId,
				RetryAfterSec: 1,
				LatencyMicros: latencyMicros,
			}
		}
	}

	return Outcome{
		Allowed:       true,
		StatusCode:    http.StatusOK,
		TenantID:      claims.TenantID,
		RouteID:       route.RouteId,
		PolicyID:      pol.PolicyId,
		LeaseID:       decision.LeaseID,
		UpstreamURL:   route.UpstreamUrl,
		QuotaLimit:    decision.QuotaLimit,
		Remaining:     remaining,
		ResetUnix:     resetUnix,
		LatencyMicros: latencyMicros,
	}
}

// WriteRateLimitHeaders populates standard rate-limit headers on an HTTP response.
func WriteRateLimitHeaders(h http.Header, out Outcome) {
	if out.QuotaLimit > 0 {
		h.Set("X-RateLimit-Limit", strconv.FormatInt(out.QuotaLimit, 10))
		h.Set("X-RateLimit-Remaining", strconv.FormatInt(out.Remaining, 10))
	}
	if out.ResetUnix > 0 {
		h.Set("X-RateLimit-Reset", strconv.FormatInt(out.ResetUnix, 10))
	}
	if !out.Allowed && out.RetryAfterSec > 0 {
		h.Set("Retry-After", strconv.FormatInt(out.RetryAfterSec, 10))
	}
}
