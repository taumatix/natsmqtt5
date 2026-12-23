package revocation

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ca struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newCert(t *testing.T, parent *ca, cn string, serial int64, isCA bool) *ca {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, BasicConstraintsValid: true, IsCA: isCA,
	}
	signer, signerKey := tmpl, key
	if parent != nil {
		signer, signerKey = parent.cert, parent.key
	}
	if isCA {
		tmpl.KeyUsage |= x509.KeyUsageCertSign | x509.KeyUsageCRLSign
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signer, &key.PublicKey, signerKey)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &ca{cert: cert, key: key}
}

func (c *ca) crl(t *testing.T, next time.Time, extra []pkix.Extension, serials ...int64) []byte {
	t.Helper()
	var entries []x509.RevocationListEntry
	for _, s := range serials {
		entries = append(entries, x509.RevocationListEntry{SerialNumber: big.NewInt(s), RevocationTime: time.Now()})
	}
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number: big.NewInt(1), ThisUpdate: time.Now().Add(-time.Minute), NextUpdate: next,
		RevokedCertificateEntries: entries, ExtraExtensions: extra,
	}, c.cert, c.key)
	require.NoError(t, err)
	return der
}

func write(t *testing.T, name string, blocks ...[]byte) string {
	t.Helper()
	var out []byte
	for _, b := range blocks {
		out = append(out, pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: b})...)
	}
	p := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(p, out, 0o600))
	return p
}

// A chain of three: the leaf is checked against its intermediate's CRL and the intermediate against
// the root's. A certificate revoked at either level fails; a CA with no CRL fails, which is what makes
// a missing file visible.
func TestCRLsAreCheckedUpTheChain(t *testing.T) {
	root := newCert(t, nil, "root", 1, true)
	mid := newCert(t, root, "mid", 2, true)
	leaf := newCert(t, mid, "leaf", 3, false)
	other := newCert(t, mid, "other", 4, false)
	chain := []*x509.Certificate{leaf.cert, mid.cert, root.cert}
	cas := []*x509.Certificate{root.cert}
	next := time.Now().Add(time.Hour)

	midCRL := write(t, "mid.crl", mid.crl(t, next, nil))
	rootCRL := write(t, "root.crl", root.crl(t, next, nil))

	set, err := LoadCRLs([]string{midCRL, rootCRL}, []*x509.Certificate{root.cert, mid.cert})
	require.NoError(t, err)
	require.NoError(t, set.Check(chain, time.Now(), false))

	t.Run("revoked leaf", func(t *testing.T) {
		s, err := LoadCRLs([]string{write(t, "m", mid.crl(t, next, nil, 3)), rootCRL}, []*x509.Certificate{root.cert, mid.cert})
		require.NoError(t, err)
		var re *RevokedError
		require.ErrorAs(t, s.Check(chain, time.Now(), false), &re)
		assert.Equal(t, "3", re.Serial)
		assert.NoError(t, s.Check([]*x509.Certificate{other.cert, mid.cert, root.cert}, time.Now(), false), "another serial is fine")
	})
	t.Run("revoked intermediate", func(t *testing.T) {
		s, err := LoadCRLs([]string{midCRL, write(t, "r", root.crl(t, next, nil, 2))}, []*x509.Certificate{root.cert, mid.cert})
		require.NoError(t, err)
		assert.ErrorAs(t, s.Check(chain, time.Now(), false), new(*RevokedError))
	})
	t.Run("no CRL for the intermediate", func(t *testing.T) {
		s, err := LoadCRLs([]string{rootCRL}, cas)
		require.NoError(t, err)
		assert.ErrorContains(t, s.Check(chain, time.Now(), false), "no CRL for the issuer")
	})
	t.Run("a CRL signed by the same name with another key does not count", func(t *testing.T) {
		impostor := &ca{cert: mid.cert, key: newCert(t, nil, "mid", 9, true).key}
		forged := write(t, "f", impostor.crl(t, next, nil, 3))
		// It is not loadable against the real CAs, so it never reaches Check.
		_, err := LoadCRLs([]string{forged}, []*x509.Certificate{root.cert, mid.cert})
		assert.ErrorContains(t, err, "not signed by any certificate")
	})
	t.Run("stale", func(t *testing.T) {
		stale := write(t, "s", mid.crl(t, time.Now().Add(-time.Second), nil))
		s, err := LoadCRLs([]string{stale, rootCRL}, []*x509.Certificate{root.cert, mid.cert})
		require.NoError(t, err)
		assert.ErrorContains(t, s.Check(chain, time.Now(), false), "past its NextUpdate")
		assert.NoError(t, s.Check(chain, time.Now(), true))
	})
}

func TestLoadCRLsRefusesWhatItCannotRead(t *testing.T) {
	root := newCert(t, nil, "root", 1, true)
	cas := []*x509.Certificate{root.cert}
	next := time.Now().Add(time.Hour)

	idp := pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 28}, Critical: true, Value: []byte{0x30, 0x00}}
	delta := pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 27}, Critical: true, Value: []byte{0x02, 0x01, 0x01}}
	_, err := LoadCRLs([]string{write(t, "idp", root.crl(t, next, []pkix.Extension{idp}))}, cas)
	assert.ErrorContains(t, err, "Issuing Distribution Point")
	_, err = LoadCRLs([]string{write(t, "delta", root.crl(t, next, []pkix.Extension{delta}))}, cas)
	assert.ErrorContains(t, err, "delta CRL")

	two, err := LoadCRLs([]string{write(t, "two", root.crl(t, next, nil, 5), root.crl(t, next, nil, 6))}, cas)
	require.NoError(t, err, "several CRLs in one PEM file")
	assert.Len(t, two.entries, 2)

	der := filepath.Join(t.TempDir(), "x.crl")
	require.NoError(t, os.WriteFile(der, root.crl(t, next, nil, 5), 0o600))
	_, err = LoadCRLs([]string{der}, cas)
	assert.NoError(t, err, "DER")
}
