package api

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
)

// ValidateListenSecurity enforces that TLS certificate/key files are
// configured together and that any non-local listen address uses TLS (task
// 6.2, design D16). Loopback listens may run plaintext in local development.
func ValidateListenSecurity(listenAddr, certFile, keyFile string) error {
	addr := strings.TrimSpace(listenAddr)
	cert := strings.TrimSpace(certFile)
	key := strings.TrimSpace(keyFile)
	if (cert == "") != (key == "") {
		return errors.New("TLS certificate and key files must be configured together")
	}
	if cert != "" && key != "" {
		return nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("listen address %q must be host:port: %w", addr, err)
	}
	if isLocalListenHost(host) {
		return nil
	}
	return fmt.Errorf("non-local listen address %q requires TLS (set EXECYRA_TLS_CERT_FILE and EXECYRA_TLS_KEY_FILE)", addr)
}

func isLocalListenHost(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if h == "" {
		return false
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if addr, err := netip.ParseAddr(h); err == nil {
		return addr.Unmap().IsLoopback()
	}
	return false
}

// LoadTLSConfig loads the server certificate when both cert and key files are
// configured. It returns (nil, nil) when TLS is not configured.
func LoadTLSConfig(certFile, keyFile string) (*tls.Config, error) {
	cert := strings.TrimSpace(certFile)
	key := strings.TrimSpace(keyFile)
	if cert == "" && key == "" {
		return nil, nil
	}
	if cert == "" || key == "" {
		return nil, errors.New("TLS certificate and key files must be configured together")
	}
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, fmt.Errorf("load TLS certificate/key: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pair},
	}, nil
}
