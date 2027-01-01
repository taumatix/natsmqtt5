package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/taumatix/natsmqtt5/internal/domains/auth/credentials"
	"github.com/taumatix/natsmqtt5/internal/domains/auth/revocation"
)

// liveFiles is the TLS certificate, the client CA, the CRLs and the password file as they are now.
// load reads all of them and installs them together or not at all, which is what a start-up and
// a SIGHUP both do. A handshake reads the installed set through one atomic pointer, so a reload
// never blocks one and no handshake sees half of a change; a connection that is open keeps the
// session it negotiated.
type liveFiles struct {
	certPath, keyPath, clientCAPath string
	crlPaths                        []string
	passwordPath                    string

	// allowStaleCRL accepts a CRL past its NextUpdate; ocsp, when set, asks the responder a client
	// certificate names. Neither changes after start-up.
	allowStaleCRL bool
	ocsp          *revocation.OCSP
	policy        tlsPolicy

	authn  *credentials.Authenticator // nil without a password file
	logger *slog.Logger               // set by runContext before the first handshake

	cur atomic.Pointer[tls.Config]
}

// listenerConfig is the config both listeners are given. It holds no certificate itself: each
// handshake gets the installed set from GetConfigForClient.
func (l *liveFiles) listenerConfig() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return l.cur.Load(), nil
		},
	}
}

// load parses every configured file and, only if all of them are good, installs them. On an error
// nothing changes. The error names the flag whose file failed.
func (l *liveFiles) load() error {
	var next *tls.Config
	if l.certPath != "" {
		pair, err := tls.LoadX509KeyPair(l.certPath, l.keyPath)
		if err != nil {
			return fmt.Errorf("-tls-cert/-tls-key: %w", err)
		}
		next = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
		l.policy.apply(next)
	}
	if l.clientCAPath != "" {
		pool, cas, err := credentials.LoadClientCAs(l.clientCAPath)
		if err != nil {
			return fmt.Errorf("-tls-client-ca: %w", err)
		}
		// Verified when offered, not required, so a client with a password can use the same port.
		next.ClientCAs = pool
		next.ClientAuth = tls.VerifyClientCertIfGiven
		var crls *revocation.CRLSet
		if len(l.crlPaths) > 0 {
			if crls, err = revocation.LoadCRLs(l.crlPaths, cas); err != nil {
				return fmt.Errorf("-tls-client-crl: %w", err)
			}
		}
		if crls != nil || l.ocsp != nil {
			next.VerifyConnection = l.revocationCheck(crls)
		}
	}
	var users map[string][]byte
	if l.passwordPath != "" {
		var err error
		if users, err = credentials.LoadUsers(l.passwordPath); err != nil {
			return fmt.Errorf("-auth-password-file: %w", err)
		}
	}

	if next != nil {
		l.cur.Store(next)
	}
	if l.authn != nil && users != nil {
		l.authn.SetUsers(users)
	}
	return nil
}

// revocationCheck is run after the chain is verified, on every handshake including a resumed one.
// A client that sent no certificate has nothing to check. When the client's chains are several, one
// that passes is enough.
func (l *liveFiles) revocationCheck(crls *revocation.CRLSet) func(tls.ConnectionState) error {
	return func(st tls.ConnectionState) error {
		if len(st.PeerCertificates) == 0 {
			return nil
		}
		var first error
		for _, chain := range st.VerifiedChains {
			err := l.checkChain(crls, chain)
			if err == nil {
				return nil
			}
			if first == nil {
				first = err
			}
		}
		if first == nil {
			first = errors.New("no verified chain")
		}
		l.log().Warn("refusing a client certificate", "subject", st.PeerCertificates[0].Subject.String(), "error", first)
		return first
	}
}

func (l *liveFiles) checkChain(crls *revocation.CRLSet, chain []*x509.Certificate) error {
	if crls != nil {
		if err := crls.Check(chain, time.Now(), l.allowStaleCRL); err != nil {
			return err
		}
	}
	if l.ocsp != nil {
		return l.ocsp.Check(context.Background(), chain)
	}
	return nil
}

func (l *liveFiles) log() *slog.Logger {
	if l.logger != nil {
		return l.logger
	}
	return slog.New(slog.DiscardHandler)
}
