package api

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
)

func TestAuthenticationFailuresAndRoleScopes(t *testing.T) {
	env := newTestEnv(t)

	// Missing token.
	rec := env.do(http.MethodGet, "/v1/tasks", "", nil, nil)
	requireErrorBody(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
		t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
	}

	// Malformed or unknown credentials.
	for _, header := range []string{"Basic dXNlcjpwYXNz", "Bearer", "Bearer   ", "Bearer unknown-token"} {
		rec = env.do(http.MethodGet, "/v1/tasks", "", nil, map[string]string{"Authorization": header})
		requireErrorBody(t, rec, http.StatusUnauthorized, CodeUnauthorized)
		if !strings.EqualFold(rec.Header().Get("WWW-Authenticate"), "Bearer") {
			t.Fatalf("Authorization %q: WWW-Authenticate = %q, want Bearer", header, rec.Header().Get("WWW-Authenticate"))
		}
	}

	// Expired and revoked tokens are rejected.
	past := time.Now().Add(-time.Hour)
	env.insertAPIToken("expired-mgmt", "management", "", "expired-token", &past, nil)
	env.insertAPIToken("revoked-mgmt", "management", "", "revoked-token", nil, &past)
	for _, token := range []string{"expired-token", "revoked-token"} {
		rec = env.do(http.MethodGet, "/v1/tasks", token, nil, nil)
		requireErrorBody(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	}

	// Role scope enforcement: daemon tokens cannot call /v1/*, management
	// tokens cannot call /internal/*.
	rec = env.do(http.MethodGet, "/v1/tasks", testDaemonToken, nil, nil)
	requireErrorBody(t, rec, http.StatusForbidden, CodeForbidden)
	rec = env.do(http.MethodPost, "/internal/claims", testManagementToken, `{}`, nil)
	requireErrorBody(t, rec, http.StatusForbidden, CodeForbidden)
}

func TestDaemonIdentityDerivedFromCredentialAndAssertion(t *testing.T) {
	env := newTestEnv(t)
	incarnation := newUUIDv4(t)

	// Without a body daemon_id, the identity is derived from the credential.
	rec := env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"incarnation_id": incarnation.String(),
		"version":        "1.0.0",
		"capabilities":   map[string]any{"providers": []string{testProvider}},
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("register status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var registered scheduler.DaemonView
	decodeBody(t, rec, &registered)
	if registered.ID != testDaemonID {
		t.Fatalf("registered id = %q, want credential daemon_id %q", registered.ID, testDaemonID)
	}
	if registered.CurrentIncarnationID == nil || registered.CurrentIncarnationID.String() != incarnation.String() {
		t.Fatalf("registered current_incarnation_id = %v, want %s", registered.CurrentIncarnationID, incarnation)
	}

	// A forged daemon_id in the body is rejected with 403 before other
	// field validation, and no daemon row for daemon-2 is created.
	rec = env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"daemon_id": testDaemonID2,
	}, nil)
	requireErrorBody(t, rec, http.StatusForbidden, "DAEMON_IDENTITY_MISMATCH")

	rec = env.do(http.MethodPost, "/internal/claims", testDaemonToken, map[string]any{
		"daemon_id": testDaemonID2,
	}, nil)
	requireErrorBody(t, rec, http.StatusForbidden, "DAEMON_IDENTITY_MISMATCH")

	var daemon2Rows int
	if err := env.db.Pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM daemons WHERE id = $1`, testDaemonID2).Scan(&daemon2Rows); err != nil {
		t.Fatalf("count daemon-2: %v", err)
	}
	if daemon2Rows != 0 {
		t.Fatalf("daemon-2 rows = %d, want 0 after forged requests", daemon2Rows)
	}
}

func TestValidateListenSecurity(t *testing.T) {
	cases := []struct {
		name       string
		listenAddr string
		cert       string
		key        string
		wantErr    string
	}{
		{name: "empty host without TLS", listenAddr: ":8080", wantErr: "requires TLS"},
		{name: "all interfaces without TLS", listenAddr: "0.0.0.0:8080", wantErr: "requires TLS"},
		{name: "ipv6 all interfaces without TLS", listenAddr: "[::]:8080", wantErr: "requires TLS"},
		{name: "public hostname without TLS", listenAddr: "api.example.com:8080", wantErr: "requires TLS"},
		{name: "loopback ipv4", listenAddr: "127.0.0.1:8080"},
		{name: "localhost", listenAddr: "localhost:8080"},
		{name: "loopback ipv6", listenAddr: "[::1]:8080"},
		{name: "non-local with TLS", listenAddr: "0.0.0.0:8443", cert: "cert.pem", key: "key.pem"},
		{name: "cert without key", listenAddr: "127.0.0.1:8080", cert: "cert.pem", wantErr: "configured together"},
		{name: "key without cert", listenAddr: "127.0.0.1:8080", key: "key.pem", wantErr: "configured together"},
		{name: "invalid listen address", listenAddr: "not-an-addr", wantErr: "host:port"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateListenSecurity(tc.listenAddr, tc.cert, tc.key)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateListenSecurity(%q) error = %v, want nil", tc.listenAddr, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ValidateListenSecurity(%q) error = %v, want containing %q", tc.listenAddr, err, tc.wantErr)
			}
		})
	}
}

func TestLoadTLSConfig(t *testing.T) {
	t.Run("empty disables TLS", func(t *testing.T) {
		cfg, err := LoadTLSConfig("", "")
		if err != nil || cfg != nil {
			t.Fatalf("LoadTLSConfig empty = %v, %v; want nil, nil", cfg, err)
		}
	})
	t.Run("half configured", func(t *testing.T) {
		if _, err := LoadTLSConfig("cert.pem", ""); err == nil {
			t.Fatal("LoadTLSConfig with cert only error = nil, want error")
		}
		if _, err := LoadTLSConfig("", "key.pem"); err == nil {
			t.Fatal("LoadTLSConfig with key only error = nil, want error")
		}
	})
	t.Run("missing files", func(t *testing.T) {
		dir := t.TempDir()
		if _, err := LoadTLSConfig(filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")); err == nil {
			t.Fatal("LoadTLSConfig missing files error = nil, want error")
		}
	})
	t.Run("valid self-signed pair", func(t *testing.T) {
		certFile, keyFile := writeSelfSignedCert(t)
		cfg, err := LoadTLSConfig(certFile, keyFile)
		if err != nil {
			t.Fatalf("LoadTLSConfig valid pair: %v", err)
		}
		if cfg == nil || len(cfg.Certificates) != 1 {
			t.Fatalf("LoadTLSConfig valid pair = %+v, want one certificate", cfg)
		}
		if cfg.MinVersion < 0x0303 { // tls.VersionTLS12
			t.Fatalf("MinVersion = %#x, want >= TLS 1.2", cfg.MinVersion)
		}
	})
}

func writeSelfSignedCert(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certFile, keyFile
}

func newUUIDv4(t *testing.T) uuid.UUID {
	t.Helper()
	id, err := uuid.NewRandom()
	if err != nil {
		t.Fatalf("generate uuid: %v", err)
	}
	return id
}
