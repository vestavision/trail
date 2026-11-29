package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	gonats "github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

func TestNATSSecurityVerifiedTLS(t *testing.T) {
	opts := gonats.GetDefaultOptions()
	if err := natsSecurity("", "")(&opts); err != nil {
		t.Fatal(err)
	}
	if opts.Secure || opts.RootCAsCB != nil || opts.Nkey != "" || opts.SignatureCB != nil {
		t.Fatal("empty security settings must leave the connection unchanged")
	}

	missingCA := filepath.Join(t.TempDir(), "missing.pem")
	if err := natsSecurity(missingCA, "")(&opts); err == nil {
		t.Fatal("missing CA file must fail")
	}

	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, testCAPEM(t), 0o644); err != nil {
		t.Fatal(err)
	}
	opts = gonats.GetDefaultOptions()
	if err := natsSecurity(ca, "")(&opts); err != nil {
		t.Fatal(err)
	}
	if !opts.Secure || opts.RootCAsCB == nil {
		t.Fatal("CA file must enable verified TLS")
	}

	missingSeed := filepath.Join(t.TempDir(), "missing.nk")
	if err := natsSecurity("", missingSeed)(&opts); err == nil {
		t.Fatal("missing NKey seed must fail")
	}
	seed := filepath.Join(t.TempDir(), "user.nk")
	if err := os.WriteFile(seed, testNKeySeed(t), 0o600); err != nil {
		t.Fatal(err)
	}
	opts = gonats.GetDefaultOptions()
	if err := natsSecurity(ca, seed)(&opts); err != nil {
		t.Fatal(err)
	}
	if !opts.Secure || opts.Nkey == "" || opts.SignatureCB == nil || opts.RootCAsCB == nil {
		t.Fatal("CA and NKey must both be applied")
	}
}

func testCAPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "synthetic"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func testNKeySeed(t *testing.T) []byte {
	t.Helper()
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	seed, err := kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	return seed
}
