// Package revocation decides whether a client certificate the TLS handshake already verified has
// been revoked, from CRLs read from files (RFC 5280, section 5) or from the OCSP responder the
// certificate names (RFC 6960).
//
// It checks revocation only; chain building, expiry and key usage stay with crypto/tls.
package revocation

import (
	"bytes"
	"crypto/x509"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"time"
)

// RevokedError is returned for a certificate a CRL or an OCSP responder says is revoked.
type RevokedError struct {
	Serial string
	Source string
}

func (e *RevokedError) Error() string {
	return fmt.Sprintf("certificate with serial %s is revoked (%s)", e.Serial, e.Source)
}

// Object identifiers of CRL extensions this package does not implement (RFC 5280, 5.2.5 and 5.2.4).
// A CRL carrying one is refused at load: ignoring them would read a partial or delta list as
// complete, and "not on the list" would then mean nothing.
var (
	oidIssuingDistributionPoint = asn1.ObjectIdentifier{2, 5, 29, 28}
	oidDeltaCRLIndicator        = asn1.ObjectIdentifier{2, 5, 29, 27}
)

type crlEntry struct {
	list    *x509.RevocationList
	revoked map[string]struct{}
}

// CRLSet is a loaded, signature-checked set of CRLs. It is immutable; a reload builds a new one.
type CRLSet struct {
	entries []crlEntry
}

// LoadCRLs reads each path, PEM ("X509 CRL" blocks, several allowed) or DER, and checks every CRL's
// signature against the CAs: one of them must have signed it. A CRL no CA signed, one that does not
// parse, and a path with no CRL in it fail the load, so a typo does not become a list that revokes
// nothing.
func LoadCRLs(paths []string, cas []*x509.Certificate) (*CRLSet, error) {
	set := &CRLSet{}
	for _, path := range paths {
		raw, err := os.ReadFile(path) //nolint:gosec // G304: the path is the operator's -tls-client-crl
		if err != nil {
			return nil, err
		}
		ders, err := crlBlocks(raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		for _, der := range ders {
			list, err := x509.ParseRevocationList(der)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", path, err)
			}
			if err := checkSupported(list); err != nil {
				return nil, fmt.Errorf("%s: %w", path, err)
			}
			if !signedByAny(list, cas) {
				return nil, fmt.Errorf("%s: the CRL issued by %q is not signed by any certificate in -tls-client-ca", path, list.Issuer)
			}
			e := crlEntry{list: list, revoked: make(map[string]struct{}, len(list.RevokedCertificateEntries))}
			for _, r := range list.RevokedCertificateEntries {
				e.revoked[r.SerialNumber.String()] = struct{}{}
			}
			set.entries = append(set.entries, e)
		}
	}
	if len(set.entries) == 0 {
		return nil, errors.New("no CRL given")
	}
	return set, nil
}

func crlBlocks(raw []byte) ([][]byte, error) {
	if !bytes.Contains(raw, []byte("-----BEGIN")) {
		return [][]byte{raw}, nil
	}
	var out [][]byte
	for rest := raw; ; {
		var b *pem.Block
		b, rest = pem.Decode(rest)
		if b == nil {
			break
		}
		if b.Type == "X509 CRL" {
			out = append(out, b.Bytes)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no X509 CRL block")
	}
	return out, nil
}

func checkSupported(l *x509.RevocationList) error {
	for _, ext := range l.Extensions {
		switch {
		case ext.Id.Equal(oidIssuingDistributionPoint):
			return errors.New("a CRL with an Issuing Distribution Point (a partitioned list) is not supported")
		case ext.Id.Equal(oidDeltaCRLIndicator):
			return errors.New("a delta CRL is not supported; give the complete CRL")
		}
	}
	return nil
}

func signedByAny(l *x509.RevocationList, cas []*x509.Certificate) bool {
	for _, ca := range cas {
		if bytes.Equal(ca.RawSubject, l.RawIssuer) && l.CheckSignatureFrom(ca) == nil {
			return true
		}
	}
	return false
}

// Check checks every certificate of chain below the root against the CRLs of its issuer, the next
// certificate up. An issuer with no CRL fails the check, and so does a CRL past its NextUpdate
// unless allowStale: once CRLs are configured, "no answer" is not "not revoked". The signature is
// checked again against the issuer actually in the chain, so a CRL signed by another CA of the same
// name does not count.
func (s *CRLSet) Check(chain []*x509.Certificate, now time.Time, allowStale bool) error {
	for i := 0; i+1 < len(chain); i++ {
		cert, issuer := chain[i], chain[i+1]
		var matched, fresh bool
		for _, e := range s.entries {
			if !bytes.Equal(e.list.RawIssuer, cert.RawIssuer) || e.list.CheckSignatureFrom(issuer) != nil {
				continue
			}
			matched = true
			if _, hit := e.revoked[cert.SerialNumber.String()]; hit {
				return &RevokedError{Serial: cert.SerialNumber.String(), Source: "CRL"}
			}
			if e.list.NextUpdate.IsZero() || now.Before(e.list.NextUpdate) {
				fresh = true
			}
		}
		switch {
		case !matched:
			return fmt.Errorf("no CRL for the issuer %q of the certificate with serial %s", cert.Issuer, cert.SerialNumber)
		case !fresh && !allowStale:
			return fmt.Errorf("the CRL of %q is past its NextUpdate", cert.Issuer)
		}
	}
	return nil
}
