package gossip_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/gossip"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type testPKI struct {
	dir    string
	caPath string
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
}

func newTestPKI(t *testing.T, cn string) *testPKI {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{Organization: []string{"Sentinel-Test"}, CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	return &testPKI{dir: dir, caPath: caPath, caCert: caCert, caKey: caKey}
}

func (p *testPKI) issueGatewayCert(t *testing.T, gwID string, serial int64) (certPath, keyPath string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	uri, err := url.Parse("spiffe://sentinel/gateway/" + gwID)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{Organization: []string{"Sentinel-Test"}, CommonName: gwID},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost", gwID},
		URIs:         []*url.URL{uri},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &priv.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	svcDir := filepath.Join(p.dir, gwID)
	if err := os.MkdirAll(svcDir, 0o750); err != nil {
		t.Fatal(err)
	}
	certPath = filepath.Join(svcDir, "tls.crt")
	keyPath = filepath.Join(svcDir, "tls.key")
	// Write atomically via temp file + rename to test hot rotation.
	certTmp := certPath + ".tmp"
	keyTmp := keyPath + ".tmp"
	if err := os.WriteFile(certTmp, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyTmp, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(certTmp, certPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(keyTmp, keyPath); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func dialMTLSClient(t *testing.T, addr, certPath, keyPath, caPath string) *grpc.ClientConn {
	t.Helper()
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid ca pem")
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			c, err := tls.LoadX509KeyPair(certPath, keyPath)
			return &c, err
		},
	}
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func TestPeerMTLSIdentityBindingImpersonationRejectionAndCertRotation(t *testing.T) {
	pki := newTestPKI(t, "Sentinel-Test-CA")
	roguePKI := newTestPKI(t, "Rogue-CA")

	cert1, key1 := pki.issueGatewayCert(t, "tollgate-1", 10)
	cert2, key2 := pki.issueGatewayCert(t, "tollgate-2", 20)
	rogueCert, rogueKey := roguePKI.issueGatewayCert(t, "tollgate-2", 99)

	now := time.Now().UTC()
	winStart := now.Truncate(time.Minute)
	winEnd := winStart.Add(2 * time.Minute)
	key := tokenbucket.BucketKey{TenantID: "t-mtls", PolicyID: "p-mtls", RouteID: "r-mtls"}
	cfg := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: tokenbucket.ModeStrict, QuotaLimit: 20, QuotaWindowSeconds: 120,
		PolicyVersion: 1, Enabled: true,
	}

	eng1 := tokenbucket.NewEngine()
	eng1.UpsertLease(key, cfg, tokenbucket.LeaseState{
		LeaseID: "lease-mtls-1", PolicyID: "p-mtls", PolicyVersion: 1, FencingToken: 1,
		WindowStart: winStart, WindowEnd: winEnd, ExpiresAt: now.Add(time.Minute),
		Allocated: 10, EnforcementMode: tokenbucket.ModeStrict,
	})

	lm1 := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "tollgate-1", NodeEpoch: 1, LoanTTL: 20 * time.Second, ExpiryGrace: time.Second,
		TLSEnabled: true, CertPath: cert1, KeyPath: key1, TrustCAPath: pki.caPath,
	}, eng1, nil, nil)
	addr1, err := lm1.StartServer("127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start mTLS PeerLoanService server: %v", err)
	}
	defer lm1.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Positive: tollgate-2 borrows legitimately using its own SPIFFE certificate, acks, and returns.
	cc2 := dialMTLSClient(t, addr1, cert2, key2, pki.caPath)
	c2 := sentinelv1.NewPeerLoanServiceClient(cc2)
	grantResp, err := c2.RequestLoan(ctx, &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "tollgate-2", BorrowerEpoch: 1, TenantId: "t-mtls", RouteId: "r-mtls",
		PolicyId: "p-mtls", PolicyVersion: 1, WindowStart: timestamppb.New(winStart), WindowEnd: timestamppb.New(winEnd),
		RequestedAmount: 4, IdempotencyKey: "mtls-req-1", LoanId: "loan-mtls-1",
	})
	if err != nil || !grantResp.GetGranted() || grantResp.GetLoan().GetGrantedAmount() != 4 {
		t.Fatalf("expected legitimate mTLS RequestLoan to succeed, got err=%v resp=%+v", err, grantResp)
	}
	ackResp, err := c2.AckLoanGrant(ctx, &sentinelv1.AckLoanGrantRequest{
		LoanId: "loan-mtls-1", BorrowerNodeId: "tollgate-2", BorrowerEpoch: 1,
	})
	if err != nil || !ackResp.GetAcknowledged() {
		t.Fatalf("expected legitimate mTLS AckLoanGrant to succeed, got err=%v resp=%+v", err, ackResp)
	}

	// 2. Negative Impersonation: tollgate-3 holds a VALID CA-signed certificate ("tollgate-3"),
	// but tries to impersonate "tollgate-2" on RequestLoan, AckLoanGrant, and ReturnLoan!
	cert3, key3 := pki.issueGatewayCert(t, "tollgate-3", 30)
	cc3 := dialMTLSClient(t, addr1, cert3, key3, pki.caPath)
	c3 := sentinelv1.NewPeerLoanServiceClient(cc3)

	if _, err := c3.RequestLoan(ctx, &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "tollgate-2", BorrowerEpoch: 1, TenantId: "t-mtls", RouteId: "r-mtls",
		PolicyId: "p-mtls", PolicyVersion: 1, WindowStart: timestamppb.New(winStart), WindowEnd: timestamppb.New(winEnd),
		RequestedAmount: 1, IdempotencyKey: "imp-req", LoanId: "loan-imp-1",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("impersonated RequestLoan expected PermissionDenied, got %v", err)
	}

	if _, err := c3.AckLoanGrant(ctx, &sentinelv1.AckLoanGrantRequest{
		LoanId: "loan-mtls-1", BorrowerNodeId: "tollgate-2", BorrowerEpoch: 1,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("impersonated AckLoanGrant expected PermissionDenied, got %v", err)
	}

	if _, err := c3.ReturnLoan(ctx, &sentinelv1.ReturnLoanRequest{
		LoanId: "loan-mtls-1", BorrowerNodeId: "tollgate-2", BorrowerEpoch: 1,
		ConsumedAmount: 0, UnusedAmount: 4, IdempotencyKey: "imp-ret",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("impersonated ReturnLoan expected PermissionDenied, got %v", err)
	}

	// Wrong BorrowerEpoch from genuine tollgate-2 must also be rejected!
	if _, err := c2.ReturnLoan(ctx, &sentinelv1.ReturnLoanRequest{
		LoanId: "loan-mtls-1", BorrowerNodeId: "tollgate-2", BorrowerEpoch: 99,
		ConsumedAmount: 0, UnusedAmount: 4, IdempotencyKey: "bad-epoch-ret",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("wrong epoch ReturnLoan expected PermissionDenied, got %v", err)
	}

	// 3. Untrusted CA certificate must fail TLS handshake.
	rogueConn := dialMTLSClient(t, addr1, rogueCert, rogueKey, pki.caPath)
	if _, err := sentinelv1.NewPeerLoanServiceClient(rogueConn).RequestLoan(ctx, &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "tollgate-2", BorrowerEpoch: 1, RequestedAmount: 1, IdempotencyKey: "rogue",
	}); status.Code(err) != codes.Unavailable && status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected TLS rejection for untrusted CA client cert, got %v", err)
	}

	// 4. Zero-downtime rotation: replace BOTH server (tollgate-1) and client (tollgate-2) certs on disk
	// without restarting PeerLoanService server -> new mTLS connection works and returns the loan cleanly!
	_, _ = pki.issueGatewayCert(t, "tollgate-1", 101)
	newCert2, newKey2 := pki.issueGatewayCert(t, "tollgate-2", 201)
	cc2Rotated := dialMTLSClient(t, addr1, newCert2, newKey2, pki.caPath)
	retResp, err := sentinelv1.NewPeerLoanServiceClient(cc2Rotated).ReturnLoan(ctx, &sentinelv1.ReturnLoanRequest{
		LoanId: "loan-mtls-1", BorrowerNodeId: "tollgate-2", BorrowerEpoch: 1,
		ConsumedAmount: 1, UnusedAmount: 3, IdempotencyKey: "mtls-ret-1",
	})
	if err != nil || !retResp.GetReconciled() || retResp.GetReturnedAmount() != 3 {
		t.Fatalf("expected post-rotation mTLS ReturnLoan to reconcile 3 unused credits, got err=%v resp=%+v", err, retResp)
	}
}

func TestAtomicPeerLoanIdempotencyConcurrencyAndPayloadConflict(t *testing.T) {
	ctx := context.Background()
	clk := tokenbucket.NewFakeClock(time.Now().UTC())
	winStart := clk.Now().Truncate(time.Minute)
	winEnd := winStart.Add(time.Minute)
	key := tokenbucket.BucketKey{TenantID: "t-idem", PolicyID: "p-idem", RouteID: "r-idem"}
	cfg := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: tokenbucket.ModeStrict, QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true,
	}

	lenderEng := tokenbucket.NewEngine(tokenbucket.WithClock(clk), tokenbucket.WithNodeIdentity("tollgate-1", 1))
	lenderEng.UpsertLease(key, cfg, tokenbucket.LeaseState{
		LeaseID: "lease-idem-1", PolicyID: "p-idem", PolicyVersion: 1, FencingToken: 1,
		WindowStart: winStart, WindowEnd: winEnd, ExpiresAt: winEnd, Allocated: 20, EnforcementMode: tokenbucket.ModeStrict,
	})

	lm := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "tollgate-1", NodeEpoch: 1, AllowInsecureDevAuth: true, SharedSecret: "sec-idem",
		LoanTTL: 15 * time.Second, ExpiryGrace: 2 * time.Second,
	}, lenderEng, nil, nil)
	addr, err := lm.StartServer("127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartServer failed: %v", err)
	}
	defer lm.Stop()

	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	cli := sentinelv1.NewPeerLoanServiceClient(cc)
	metaCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(
		gossip.PeerIDHeader, "tollgate-2",
		gossip.PeerSecretHeader, "sec-idem",
	))

	// 1. Fire 20 concurrent RequestLoan calls sharing one idempotency key (and empty LoanId so a race would mint 2 IDs!).
	const workers = 20
	var wg sync.WaitGroup
	resCh := make(chan *sentinelv1.RequestLoanResponse, workers)
	errCh := make(chan error, workers)
	req := &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "tollgate-2", BorrowerEpoch: 5, TenantId: "t-idem", RouteId: "r-idem",
		PolicyId: "p-idem", PolicyVersion: 1, WindowStart: timestamppb.New(winStart), WindowEnd: timestamppb.New(winEnd),
		RequestedAmount: 4, IdempotencyKey: "atomic-idem-key-1",
	}
	startGate := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			resp, rpcErr := cli.RequestLoan(metaCtx, req)
			if rpcErr != nil {
				errCh <- rpcErr
				return
			}
			resCh <- resp
		}()
	}
	close(startGate)
	wg.Wait()
	close(resCh)
	close(errCh)

	for rpcErr := range errCh {
		t.Fatalf("unexpected concurrent RequestLoan error: %v", rpcErr)
	}
	var firstLoanID string
	for resp := range resCh {
		if !resp.GetGranted() || resp.GetLoan().GetGrantedAmount() != 4 {
			t.Fatalf("expected identical granted=4 outcome, got %+v", resp)
		}
		if firstLoanID == "" {
			firstLoanID = resp.GetLoan().GetLoanId()
		} else if resp.GetLoan().GetLoanId() != firstLoanID {
			t.Fatalf("concurrent duplicate idempotency key minted distinct loan IDs: %q vs %q", firstLoanID, resp.GetLoan().GetLoanId())
		}
	}
	snap, _ := lenderEng.GetLeaseSnapshot(key)
	if snap.LoanedOut != 4 {
		t.Fatalf("expected LoanedOut=4 (exact single reservation under concurrency), got %d", snap.LoanedOut)
	}

	// 2. Conflicting payload reusing same idempotency key MUST fail with codes.AlreadyExists.
	conflictReq := &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "tollgate-2", BorrowerEpoch: 5, TenantId: "t-idem", RouteId: "r-idem",
		PolicyId: "p-idem", PolicyVersion: 1, WindowStart: timestamppb.New(winStart), WindowEnd: timestamppb.New(winEnd),
		RequestedAmount: 2, IdempotencyKey: "atomic-idem-key-1",
	}
	if _, err := cli.RequestLoan(metaCtx, conflictReq); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected codes.AlreadyExists for conflicting payload on granted idem key, got %v", err)
	}

	// 3. Deterministic rejection outcome MUST also be idempotent and reject payload conflicts.
	rejReq := &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "tollgate-2", BorrowerEpoch: 5, TenantId: "t-idem", RouteId: "r-idem",
		PolicyId: "p-idem", PolicyVersion: 99, WindowStart: timestamppb.New(winStart), WindowEnd: timestamppb.New(winEnd),
		RequestedAmount: 3, IdempotencyKey: "atomic-idem-rej-1",
	}
	r1, err := cli.RequestLoan(metaCtx, rejReq)
	if err != nil || r1.GetGranted() || r1.GetRejectionReason() != "POLICY_VERSION_MISMATCH" {
		t.Fatalf("expected deterministic rejection POLICY_VERSION_MISMATCH, got err=%v resp=%+v", err, r1)
	}
	r2, err := cli.RequestLoan(metaCtx, rejReq)
	if err != nil || r2.GetGranted() || r2.GetRejectionReason() != "POLICY_VERSION_MISMATCH" {
		t.Fatalf("expected idempotent cached rejection, got err=%v resp=%+v", err, r2)
	}
	rejConflict := &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "tollgate-2", BorrowerEpoch: 5, TenantId: "t-idem", RouteId: "r-idem",
		PolicyId: "p-idem", PolicyVersion: 99, WindowStart: timestamppb.New(winStart), WindowEnd: timestamppb.New(winEnd),
		RequestedAmount: 5, IdempotencyKey: "atomic-idem-rej-1",
	}
	if _, err := cli.RequestLoan(metaCtx, rejConflict); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected codes.AlreadyExists for conflicting payload on rejected idem key, got %v", err)
	}
}

func TestValidatePrivateKeyPermissionsAndRejectInsecureModes(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(keyPath, []byte("dummy-key"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := gossip.ValidatePrivateKeyFile(dir); err == nil {
		t.Fatal("expected ValidatePrivateKeyFile to reject a directory path")
	}
	if err := gossip.ValidatePrivateKeyFile(keyPath); err != nil {
		t.Fatalf("expected existing key file to pass ValidatePrivateKeyFile, got %v", err)
	}
	for _, secureMode := range []os.FileMode{0o400, 0o600, 0o440, 0o640} {
		if err := gossip.ValidatePrivateKeyMode(keyPath, secureMode, true); err != nil {
			t.Fatalf("expected POSIX mode %#o accepted, got %v", secureMode, err)
		}
	}
	for _, insecureMode := range []os.FileMode{0o444, 0o644, 0o660, 0o666, 0o700, 0o755} {
		if err := gossip.ValidatePrivateKeyMode(keyPath, insecureMode, true); err == nil {
			t.Fatalf("expected POSIX mode %#o rejected", insecureMode)
		}
	}
}

func TestTryBorrowDoesNotEmitUnusedReturnForDuplicateOrPartialGrant(t *testing.T) {
	wStart := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	clk := tokenbucket.NewFakeClock(wStart.Add(5 * time.Second))
	key := tokenbucket.BucketKey{TenantID: "t-dupret", PolicyID: "p-dupret", RouteID: "r-dupret"}
	cfg := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: tokenbucket.ModeStrict, QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true,
	}
	wEnd := wStart.Add(time.Minute)

	borrowerEng := tokenbucket.NewEngine(tokenbucket.WithClock(clk), tokenbucket.WithNodeIdentity("tollgate-2", 2))
	loan := tokenbucket.BorrowedLoan{
		LoanID: "loan-already-spent-1", BorrowerNodeID: "tollgate-2", BorrowerEpoch: 2,
		LenderNodeID: "tollgate-1", SourceLeaseID: "lease-lender", PolicyVersion: 1,
		WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: wStart.Add(30 * time.Second), GrantedAmount: 4,
	}
	if res := borrowerEng.ApplyBorrowedLoan(key, cfg, loan); !res.Applied {
		t.Fatalf("expected initial grant applied, got %+v", res)
	}
	// Consume 2 out of 4 borrowed credits.
	for i := 0; i < 2; i++ {
		if d := borrowerEng.Allow(key, cfg, 1); !d.Allowed {
			t.Fatalf("expected allow %d", i)
		}
	}
	// Simulate redelivery: must classify as DUPLICATE_PARTIAL with Consumed=2 so no full-unused ReturnLoan is issued.
	dupRes := borrowerEng.ApplyBorrowedLoan(key, cfg, loan)
	if dupRes.Applied || dupRes.Status != tokenbucket.ApplyLoanStatusDuplicatePartial || !dupRes.AcceptedBefore || dupRes.Consumed != 2 {
		t.Fatalf("expected DUPLICATE_PARTIAL with Consumed=2, got %+v", dupRes)
	}
	// Simulate restart to epoch 3 and replay old epoch 2 grant: must return INVALID + BORROWER_EPOCH_MISMATCH
	// and never falsely mark Consumed=0 unused for return.
	restarted := tokenbucket.NewEngine(tokenbucket.WithClock(clk), tokenbucket.WithNodeIdentity("tollgate-2", 3))
	postRestartRes := restarted.ApplyBorrowedLoan(key, cfg, loan)
	if postRestartRes.Status != tokenbucket.ApplyLoanStatusInvalid || postRestartRes.Reason != "BORROWER_EPOCH_MISMATCH" {
		t.Fatalf("expected BORROWER_EPOCH_MISMATCH after restart, got %+v", postRestartRes)
	}
}

func TestStartMembershipResolvesHostnameAdvertiseAddr(t *testing.T) {
	m, err := gossip.StartMembership(gossip.MembershipConfig{
		GatewayID:     "gw-host-resolve",
		NodeEpoch:     1,
		BindAddr:      "127.0.0.1",
		BindPort:      0,
		AdvertiseAddr: "localhost",
		PeerRPCAddr:   "localhost:9092",
	})
	if err != nil {
		t.Fatalf("expected hostname AdvertiseAddr to resolve cleanly, got: %v", err)
	}
	defer func() { _ = m.Leave(0) }()
	if m.LocalPort() <= 0 {
		t.Fatalf("expected valid bound SWIM port, got %d", m.LocalPort())
	}
}
