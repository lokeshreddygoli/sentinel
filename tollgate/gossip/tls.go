package gossip

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"time"
)

// ValidatePrivateKeyMode checks that a TLS private key file mode grants no world access
// and no group write/execute or owner execute bits under POSIX permissions.
func ValidatePrivateKeyMode(path string, mode fs.FileMode, enforcePOSIX bool) error {
	if mode.IsDir() {
		return fmt.Errorf("private key path %q is a directory", path)
	}
	if !enforcePOSIX {
		return nil
	}
	perm := mode.Perm()
	if perm&0o137 != 0 {
		return fmt.Errorf("insecure private key permissions %#o on %q (expected 0400/0600 or 0440/0640 without world or group-write access)", perm, path)
	}
	return nil
}

// ValidatePrivateKeyFile verifies a private key file exists, is regular, and obeys secure permissions.
func ValidatePrivateKeyFile(path string) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("private key path is empty")
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat private key %q: %w", path, err)
	}
	return ValidatePrivateKeyMode(path, info.Mode(), runtime.GOOS != "windows")
}

// BuildHTTPServerTLS builds a reloadable TLS 1.2+ HTTP server configuration enforcing
// secure key permissions and optional mutual TLS client certificate verification.
func BuildHTTPServerTLS(certPath, keyPath, clientCAPath string) (*tls.Config, error) {
	if err := ValidatePrivateKeyFile(keyPath); err != nil {
		return nil, err
	}
	if _, err := tls.LoadX509KeyPair(certPath, keyPath); err != nil {
		return nil, fmt.Errorf("load HTTP TLS keypair %q: %w", certPath, err)
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			if err := ValidatePrivateKeyFile(keyPath); err != nil {
				return nil, err
			}
			c, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err != nil {
				return nil, err
			}
			return &c, nil
		},
	}
	if strings.TrimSpace(clientCAPath) != "" {
		caBytes, err := os.ReadFile(clientCAPath)
		if err != nil {
			return nil, fmt.Errorf("read HTTP client CA %q: %w", clientCAPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("invalid HTTP client CA PEM %q", clientCAPath)
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// ProbeReadyz probes the local /readyz endpoint over HTTP or verified HTTPS/mTLS.
func ProbeReadyz(ctx context.Context, listenAddr, defaultPort string, useTLS bool, caPath, clientCert, clientKey string) error {
	scheme := "http"
	if useTLS {
		scheme = "https"
	}
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil || port == "" {
		port = defaultPort
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	targetURL := fmt.Sprintf("%s://%s/readyz", scheme, net.JoinHostPort(host, port))

	tr := &http.Transport{}
	if useTLS {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if strings.TrimSpace(caPath) != "" {
			caBytes, err := os.ReadFile(caPath)
			if err != nil {
				return fmt.Errorf("read trust CA %q: %w", caPath, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caBytes) {
				return fmt.Errorf("invalid trust CA PEM %q", caPath)
			}
			tlsCfg.RootCAs = pool
		}
		if strings.TrimSpace(clientCert) != "" && strings.TrimSpace(clientKey) != "" {
			if err := ValidatePrivateKeyFile(clientKey); err != nil {
				return err
			}
			cert, err := tls.LoadX509KeyPair(clientCert, clientKey)
			if err != nil {
				return fmt.Errorf("load probe client keypair: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
		tr.TLSClientConfig = tlsCfg
	}
	defer tr.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Transport: tr, Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("readiness probe %s returned HTTP %d", targetURL, resp.StatusCode)
	}
	return nil
}
