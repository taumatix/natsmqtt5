package revocation

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"golang.org/x/crypto/ocsp"
)

const (
	// maxResponse caps what is read from a responder; a signed OCSP response with a few
	// certificates is a few kilobytes.
	maxResponse = 128 << 10
	// maxCached bounds the cache, which a client presenting many certificates could otherwise grow.
	maxCached = 4096
	// maxResponders is how many of a certificate's responder URLs are tried, so a handshake waits for
	// a bounded time.
	maxResponders = 3
	// clockSkew is how far in the future a response's ThisUpdate may be.
	clockSkew = 5 * time.Minute
)

// OCSP asks the responder named in a client certificate's Authority Information Access extension
// whether the certificate is revoked. It contacts only http and https URLs, follows no redirect,
// reads at most 128 KiB and gives each request Timeout. Answers are kept until their NextUpdate.
type OCSP struct {
	// SoftFail lets a certificate through when no definite answer comes (no responder URL, an
	// unreachable or slow responder, an unsigned or malformed answer, a status of unknown). A
	// response that says revoked always refuses.
	SoftFail bool
	// Timeout bounds one request; 5 seconds when zero.
	Timeout time.Duration
	// Client is the HTTP client; nil builds one that follows no redirect.
	Client *http.Client
	// Now is the clock; time.Now when nil.
	Now func() time.Time

	once  sync.Once
	mu    sync.Mutex
	cache map[string]cached
}

type cached struct {
	revoked bool
	until   time.Time
}

func (o *OCSP) init() {
	o.once.Do(func() {
		o.cache = map[string]cached{}
		if o.Client == nil {
			o.Client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		}
		if o.Timeout == 0 {
			o.Timeout = 5 * time.Second
		}
		if o.Now == nil {
			o.Now = time.Now
		}
	})
}

// Check asks about the leaf of chain; chain[1] is its issuer.
func (o *OCSP) Check(ctx context.Context, chain []*x509.Certificate) error {
	o.init()
	if len(chain) < 2 {
		return o.indefinite(errors.New("the certificate has no issuer in the chain to ask about"))
	}
	leaf, issuer := chain[0], chain[1]
	key := string(issuer.RawSubjectPublicKeyInfo) + "/" + leaf.SerialNumber.String()
	if hit, ok := o.lookup(key); ok {
		if hit.revoked {
			return &RevokedError{Serial: leaf.SerialNumber.String(), Source: "OCSP"}
		}
		return nil
	}
	var urls []string
	for _, u := range leaf.OCSPServer {
		if len(urls) == maxResponders {
			break
		}
		if p, err := url.Parse(u); err == nil && (p.Scheme == "http" || p.Scheme == "https") && p.Host != "" {
			urls = append(urls, u)
		}
	}
	if len(urls) == 0 {
		return o.indefinite(errors.New("the certificate names no http or https OCSP responder"))
	}
	var last error
	for _, u := range urls {
		resp, err := o.ask(ctx, u, leaf, issuer)
		if err != nil {
			last = err
			continue
		}
		switch resp.Status {
		case ocsp.Good, ocsp.Revoked:
			revoked := resp.Status == ocsp.Revoked
			o.store(key, cached{revoked: revoked, until: resp.NextUpdate})
			if revoked {
				return &RevokedError{Serial: leaf.SerialNumber.String(), Source: "OCSP"}
			}
			return nil
		default:
			last = errors.New("the responder does not know the certificate")
		}
	}
	return o.indefinite(last)
}

func (o *OCSP) indefinite(err error) error {
	if o.SoftFail {
		return nil
	}
	return fmt.Errorf("no OCSP answer: %w", err)
}

func (o *OCSP) lookup(key string) (cached, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	c, ok := o.cache[key]
	if ok && !o.Now().Before(c.until) {
		delete(o.cache, key)
		return cached{}, false
	}
	return c, ok
}

func (o *OCSP) store(key string, c cached) {
	if c.until.IsZero() {
		return // no NextUpdate: the answer is not good for any later handshake
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.cache) >= maxCached {
		now := o.Now()
		for k, v := range o.cache {
			if !now.Before(v.until) {
				delete(o.cache, k)
			}
		}
		if len(o.cache) >= maxCached {
			return
		}
	}
	o.cache[key] = c
}

func (o *OCSP) ask(ctx context.Context, responder string, leaf, issuer *x509.Certificate) (*ocsp.Response, error) {
	body, err := ocsp.CreateRequest(leaf, issuer, nil)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, responder, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/ocsp-request")
	res, err := o.Client.Do(req) //nolint:gosec // G107/G704: the URL is the one the verified certificate names, scheme-checked above
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the responder answered HTTP %d", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxResponse {
		return nil, errors.New("the responder's answer is larger than 128 KiB")
	}
	// Checks the signature (the issuer's, or a responder certificate the issuer signed) and that
	// the answer is about this certificate.
	resp, err := ocsp.ParseResponseForCert(raw, leaf, issuer)
	if err != nil {
		return nil, err
	}
	now := o.Now()
	if resp.ThisUpdate.After(now.Add(clockSkew)) {
		return nil, errors.New("the answer is dated in the future")
	}
	if !resp.NextUpdate.IsZero() && !now.Before(resp.NextUpdate) {
		return nil, errors.New("the answer is past its NextUpdate")
	}
	return resp, nil
}
