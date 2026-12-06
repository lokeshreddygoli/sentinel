package auth

import (
	"context"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	ErrMissingToken  = errors.New("missing bearer token")
	ErrInvalidToken  = errors.New("invalid or expired token")
	ErrNoSigningKeys = errors.New("no JWT verification keys cached")
	ErrMissingTenant = errors.New("token missing tenant_id claim")
)

// Claims represents validated identity claims extracted from an Arbiter-issued JWT.
type Claims struct {
	TenantID string
	ClientID string
	JTI      string
	Roles    []string
}

type jwkDocument struct {
	Keys []jwkKey `json:"keys"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
}

type cachedToken struct {
	claims     Claims
	expiresAt  time.Time
	notBefore  time.Time
	keyVersion uint64
}

// Verifier validates RS256 OAuth2 access tokens locally using cached JWKS public keys.
type Verifier struct {
	jwksURL    string
	issuer     string
	audience   string
	httpClient *http.Client

	mu         sync.RWMutex
	keys       map[string]*rsa.PublicKey
	keyVersion uint64

	cacheMu    sync.RWMutex
	tokenCache map[string]cachedToken
}

// NewVerifier creates a local JWT verifier backed by Arbiter's JWKS endpoint.
func NewVerifier(jwksURL, issuer, audience string, httpClient *http.Client) *Verifier {
	if audience == "" {
		audience = "sentinel-api"
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	return &Verifier{
		jwksURL:    jwksURL,
		issuer:     issuer,
		audience:   audience,
		httpClient: httpClient,
		keys:       make(map[string]*rsa.PublicKey),
		tokenCache: make(map[string]cachedToken),
	}
}

// NewVerifierWithTLS constructs a Verifier that rejects non-HTTPS JWKS URLs in production and
// pins TLS validation to the configured trust CA bundle when provided.
func NewVerifierWithTLS(jwksURL, issuer, audience, trustCAPath string, allowInsecureHTTP bool) (*Verifier, error) {
	u := strings.TrimSpace(jwksURL)
	if u == "" {
		return nil, errors.New("JWKS URL is required")
	}
	if !allowInsecureHTTP && !strings.HasPrefix(strings.ToLower(u), "https://") {
		return nil, fmt.Errorf("insecure JWKS URL %q forbidden outside explicit dev mode (https:// required)", u)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if strings.TrimSpace(trustCAPath) != "" {
		caBytes, err := os.ReadFile(trustCAPath)
		if err != nil {
			return nil, fmt.Errorf("read JWKS trust CA %s: %w", trustCAPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("invalid JWKS trust CA PEM at %s", trustCAPath)
		}
		tlsCfg.RootCAs = pool
	}
	tr.TLSClientConfig = tlsCfg
	client := &http.Client{Timeout: 5 * time.Second, Transport: tr}
	return NewVerifier(u, issuer, audience, client), nil
}

// SetKeysForTest installs verification keys directly for unit and integration testing.
func (v *Verifier) SetKeysForTest(keys map[string]*rsa.PublicKey) {
	v.mu.Lock()
	v.keys = make(map[string]*rsa.PublicKey, len(keys))
	for k, val := range keys {
		v.keys[k] = val
	}
	v.keyVersion++
	v.mu.Unlock()

	v.cacheMu.Lock()
	clear(v.tokenCache)
	v.cacheMu.Unlock()
}

// RefreshJWKS fetches and parses RSA public keys from the configured JWKS endpoint.
func (v *Verifier) RefreshJWKS(ctx context.Context) error {
	if v.jwksURL == "" {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return err
	}
	resp, err := v.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("jwks fetch returned status %d", resp.StatusCode)
	}

	var doc jwkDocument
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return err
	}

	parsed := make(map[string]*rsa.PublicKey, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Kty != "RSA" || k.N == "" || k.E == "" {
			continue
		}
		pub, err := parseRSAPublicKey(k.N, k.E)
		if err != nil {
			continue
		}
		kid := k.Kid
		if kid == "" {
			kid = "default"
		}
		parsed[kid] = pub
	}
	if len(parsed) == 0 {
		return errors.New("jwks response contained zero valid RSA keys")
	}

	v.mu.Lock()
	v.keys = parsed
	v.keyVersion++
	v.mu.Unlock()

	v.cacheMu.Lock()
	clear(v.tokenCache)
	v.cacheMu.Unlock()
	return nil
}

// StartRefreshLoop periodically refreshes JWKS keys in the background until ctx is cancelled.
func (v *Verifier) StartRefreshLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 60 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = v.RefreshJWKS(ctx)
			}
		}
	}()
}

// VerifyAuthorizationHeader validates a "Bearer <token>" header locally using real time.
func (v *Verifier) VerifyAuthorizationHeader(header string) (Claims, error) {
	return v.VerifyAuthorizationHeaderAt(header, time.Now().UTC())
}

// VerifyAuthorizationHeaderAt validates a "Bearer <token>" header at a deterministic instant.
func (v *Verifier) VerifyAuthorizationHeaderAt(header string, now time.Time) (Claims, error) {
	if header == "" {
		return Claims{}, ErrMissingToken
	}
	parts := strings.SplitN(strings.TrimSpace(header), " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || strings.TrimSpace(parts[1]) == "" {
		return Claims{}, ErrMissingToken
	}
	return v.VerifyTokenAt(strings.TrimSpace(parts[1]), now)
}

// VerifyToken verifies an RS256 JWT token string against cached public keys.
func (v *Verifier) VerifyToken(tokenStr string) (Claims, error) {
	return v.VerifyTokenAt(tokenStr, time.Now().UTC())
}

// VerifyTokenAt verifies an RS256 JWT token string against cached public keys at a given time.
func (v *Verifier) VerifyTokenAt(tokenStr string, now time.Time) (Claims, error) {
	v.mu.RLock()
	keyCount := len(v.keys)
	keyVer := v.keyVersion
	v.mu.RUnlock()
	if keyCount == 0 {
		return Claims{}, ErrNoSigningKeys
	}

	v.cacheMu.RLock()
	entry, hit := v.tokenCache[tokenStr]
	v.cacheMu.RUnlock()
	if hit && entry.keyVersion == keyVer && now.Before(entry.expiresAt) && (entry.notBefore.IsZero() || !now.Before(entry.notBefore)) {
		return entry.claims, nil
	}

	opts := []jwt.ParserOption{
		jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg()}),
		jwt.WithExpirationRequired(),
		jwt.WithAudience(v.audience),
		jwt.WithLeeway(5 * time.Second),
		jwt.WithTimeFunc(func() time.Time { return now }),
	}
	if v.issuer != "" {
		opts = append(opts, jwt.WithIssuer(v.issuer))
	}

	mapClaims := jwt.MapClaims{}
	parsed, err := jwt.ParseWithClaims(tokenStr, mapClaims, func(token *jwt.Token) (any, error) {
		v.mu.RLock()
		defer v.mu.RUnlock()
		if kid, ok := token.Header["kid"].(string); ok && kid != "" {
			if pub, exists := v.keys[kid]; exists {
				return pub, nil
			}
			return nil, fmt.Errorf("unknown kid %q", kid)
		}
		if len(v.keys) == 1 {
			for _, pub := range v.keys {
				return pub, nil
			}
		}
		return nil, errors.New("missing kid header")
	}, opts...)
	if err != nil || !parsed.Valid {
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}

	tenantID, _ := mapClaims["tenant_id"].(string)
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return Claims{}, ErrMissingTenant
	}
	clientID, _ := mapClaims["client_id"].(string)
	if clientID == "" {
		clientID, _ = mapClaims["sub"].(string)
	}
	jti, _ := mapClaims["jti"].(string)

	var roles []string
	if rawRoles, ok := mapClaims["roles"].([]any); ok {
		for _, r := range rawRoles {
			if rs, ok := r.(string); ok {
				roles = append(roles, rs)
			}
		}
	}

	claims := Claims{
		TenantID: tenantID,
		ClientID: clientID,
		JTI:      jti,
		Roles:    roles,
	}
	if len(tokenStr) <= 8192 {
		if expClaim, expErr := mapClaims.GetExpirationTime(); expErr == nil && expClaim != nil && expClaim.Time.After(now) {
			var nbf time.Time
			if nbfClaim, nbfErr := mapClaims.GetNotBefore(); nbfErr == nil && nbfClaim != nil {
				nbf = nbfClaim.Time
			}
			v.cacheMu.Lock()
			if len(v.tokenCache) >= 10000 {
				clear(v.tokenCache)
			}
			v.tokenCache[tokenStr] = cachedToken{
				claims:     claims,
				expiresAt:  expClaim.Time,
				notBefore:  nbf,
				keyVersion: keyVer,
			}
			v.cacheMu.Unlock()
		}
	}
	return claims, nil
}

func parseRSAPublicKey(nB64, eB64 string) (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(nB64)
	if err != nil {
		return nil, err
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(eB64)
	if err != nil {
		return nil, err
	}
	n := new(big.Int).SetBytes(nBytes)
	e := new(big.Int).SetBytes(eBytes)
	if !e.IsInt64() {
		return nil, errors.New("invalid RSA exponent")
	}
	return &rsa.PublicKey{N: n, E: int(e.Int64())}, nil
}
