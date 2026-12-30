package reachcache

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
)

type tlsFileSet struct {
	ca   string
	cert string
	key  string
}

func generateTLSFiles(t *testing.T, cn string) tlsFileSet {
	t.Helper()
	dir, err := os.MkdirTemp(".", ".testtmp-")
	if err != nil {
		t.Fatalf("create temp dir in workspace: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn + "-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	srvTpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatal(err)
	}

	caFile := filepath.Join(dir, "ca.pem")
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return tlsFileSet{ca: caFile, cert: certFile, key: keyFile}
}

func TestNodeTokenAuthentication(t *testing.T) {
	valueGetter := func(i int) GroupConfig {
		idx := i
		return GroupConfig{
			Name: "items", MaxBytes: 1 << 20,
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
			}),
		}
	}

	t.Run("matching tokens", func(t *testing.T) {
		addrA, addrB := freeAddr(t), freeAddr(t)
		resA := newTestResolver(addrA, addrB)
		resB := newTestResolver(addrA, addrB)
		mk := func(addr string, res *testResolver) NodeConfig {
			cfg := insecureNodeConfig(addr, res)
			cfg.AuthToken = "secret"
			return cfg
		}
		nodeA, _ := mustStartNode(t, mk(addrA, resA), valueGetter(0))
		_, _ = mustStartNode(t, mk(addrB, resB), valueGetter(1))
		gA := nodeA.groups["items"]
		key := findKeyForNode(t, nodeA, addrB, "tok")
		v, err := gA.Get(context.Background(), key)
		if err != nil || v.String() != fmt.Sprintf("node-1:%s", key) {
			t.Fatalf("Get with matching token = (%q, %v)", v.String(), err)
		}
	})

	for _, tc := range []struct {
		name  string
		token string
	}{
		{"wrong token", "wrong"},
		{"missing token", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addrA, addrB := freeAddr(t), freeAddr(t)
			resA := newTestResolver(addrA, addrB)
			resB := newTestResolver(addrA, addrB)
			cfgA := insecureNodeConfig(addrA, resA)
			cfgA.AuthToken = tc.token
			cfgB := insecureNodeConfig(addrB, resB)
			cfgB.AuthToken = "server-secret"
			nodeA, _ := mustStartNode(t, cfgA, valueGetter(0))
			_, _ = mustStartNode(t, cfgB, valueGetter(1))
			gA := nodeA.groups["items"]
			key := findKeyForNode(t, nodeA, addrB, "badtok")
			_, err := gA.Get(context.Background(), key)
			if err == nil {
				t.Fatal("Get with bad token succeeded")
			}
			var pe *PeerError
			if !errors.As(err, &pe) || pe.Code != codes.Unauthenticated {
				t.Fatalf("bad token error = %v, want PeerError Unauthenticated", err)
			}
		})
	}
}

func TestNodeTLSWithToken(t *testing.T) {
	files := generateTLSFiles(t, "cluster1")
	valueGetter := func(i int) GroupConfig {
		idx := i
		return GroupConfig{
			Name: "items", MaxBytes: 1 << 20,
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
			}),
		}
	}

	addrA, addrB := freeAddr(t), freeAddr(t)
	resA := newTestResolver(addrA, addrB)
	resB := newTestResolver(addrA, addrB)
	mk := func(addr string, res *testResolver) NodeConfig {
		return NodeConfig{
			ServiceName:   "secure-svc",
			ListenAddr:    addr,
			AdvertiseAddr: addr,
			Discovery:     res,
			TLS: &TLSConfig{
				CertFile:   files.cert,
				KeyFile:    files.key,
				CAFile:     files.ca,
				ServerName: "localhost",
			},
			AuthToken:  "secret",
			RPCTimeout: 2 * time.Second,
		}
	}
	nodeA, _ := mustStartNode(t, mk(addrA, resA), valueGetter(0))
	_, _ = mustStartNode(t, mk(addrB, resB), valueGetter(1))
	gA := nodeA.groups["items"]
	key := findKeyForNode(t, nodeA, addrB, "tls")
	v, err := gA.Get(context.Background(), key)
	if err != nil || v.String() != fmt.Sprintf("node-1:%s", key) {
		t.Fatalf("TLS Get = (%q, %v), want node-1 value", v.String(), err)
	}
}

func TestNodeTLSMismatchFails(t *testing.T) {
	good := generateTLSFiles(t, "good")
	bad := generateTLSFiles(t, "bad")
	valueGetter := func(i int) GroupConfig {
		idx := i
		return GroupConfig{
			Name: "items", MaxBytes: 1 << 20,
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
			}),
		}
	}

	addrA, addrB := freeAddr(t), freeAddr(t)
	resA := newTestResolver(addrA, addrB)
	resB := newTestResolver(addrA, addrB)
	mk := func(addr string, res *testResolver, cert, key, ca string) NodeConfig {
		return NodeConfig{
			ServiceName:   "secure-svc",
			ListenAddr:    addr,
			AdvertiseAddr: addr,
			Discovery:     res,
			TLS: &TLSConfig{
				CertFile:   cert,
				KeyFile:    key,
				CAFile:     ca,
				ServerName: "localhost",
			},
			AuthToken:  "secret",
			RPCTimeout: 500 * time.Millisecond,
		}
	}
	// A trusts the wrong CA, so verifying B's certificate must fail.
	nodeA, _ := mustStartNode(t, mk(addrA, resA, good.cert, good.key, bad.ca), valueGetter(0))
	_, _ = mustStartNode(t, mk(addrB, resB, good.cert, good.key, good.ca), valueGetter(1))
	gA := nodeA.groups["items"]
	key := findKeyForNode(t, nodeA, addrB, "mismatch")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := gA.Get(ctx, key)
	if err == nil {
		t.Fatal("Get with mismatched TLS CA succeeded")
	}
	var pe *PeerError
	if !errors.As(err, &pe) {
		t.Fatalf("TLS mismatch error = %v, want *PeerError", err)
	}
	if !errors.Is(err, ErrPeerUnavailable) && pe.Code != codes.Unavailable && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("TLS mismatch error = %v (code=%s)", err, pe.Code)
	}
}
