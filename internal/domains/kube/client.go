// Package kube is the little of the Kubernetes API the broker needs: a client
// with a service account's credentials, an informer that keeps a collection
// current by list and watch, and a status patch. It knows nothing of what the
// objects mean.
package kube

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ServiceAccountDir is where a Pod's credentials are mounted.
const ServiceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// Config says where the API server is and how to authenticate to it.
type Config struct {
	// Server is the API server's https URL.
	Server string
	// TokenFile is read at every request, since the kubelet rotates it.
	TokenFile string
	// CAFile holds the certificates the server's is checked against.
	CAFile string
}

// InCluster is the configuration a Pod is given. A field already set is kept.
func InCluster(c Config, getenv func(string) string) (Config, error) {
	if c.Server == "" {
		host, port := getenv("KUBERNETES_SERVICE_HOST"), getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return c, errors.New("not in a Pod (KUBERNETES_SERVICE_HOST is unset); name the API server")
		}
		c.Server = "https://" + net.JoinHostPort(host, port)
	}
	if c.TokenFile == "" {
		c.TokenFile = filepath.Join(ServiceAccountDir, "token")
	}
	if c.CAFile == "" {
		c.CAFile = filepath.Join(ServiceAccountDir, "ca.crt")
	}
	return c, nil
}

// PodNamespace is the namespace the Pod runs in.
func PodNamespace() (string, error) {
	raw, err := os.ReadFile(filepath.Join(ServiceAccountDir, "namespace"))
	return strings.TrimSpace(string(raw)), err
}

// Client makes authenticated requests to one API server.
type Client struct {
	server    string
	tokenFile string
	http      *http.Client
}

// New reads the CA and checks the token can be read.
func New(c Config) (*Client, error) {
	u, err := url.Parse(c.Server)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return nil, fmt.Errorf("the API server %q is not an https URL", c.Server)
	}
	pem, err := os.ReadFile(c.CAFile)
	if err != nil {
		return nil, fmt.Errorf("reading the API server's CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("no PEM certificate in " + c.CAFile)
	}
	client := &Client{
		server:    strings.TrimSuffix(c.Server, "/"),
		tokenFile: c.TokenFile,
		http: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig:       &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
				ResponseHeaderTimeout: 30 * time.Second,
				ForceAttemptHTTP2:     true,
			},
			// A redirect would take the token somewhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	if _, err := client.token(); err != nil {
		return nil, err
	}
	return client, nil
}

func (c *Client) token() (string, error) {
	raw, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return "", fmt.Errorf("reading the service account token: %w", err)
	}
	return strings.TrimSpace(string(raw)), nil
}

// StatusError is a response outside 2xx.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("the API server answered %d: %s", e.Code, e.Message)
}

// do returns the response of a 2xx request, whose body the caller closes.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, contentType string, body []byte) (*http.Response, error) {
	token, err := c.token()
	if err != nil {
		return nil, err
	}
	target := c.server + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode/100 != 2 {
		defer func() { _ = res.Body.Close() }()
		var status struct{ Message string }
		_ = json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&status)
		return nil, &StatusError{Code: res.StatusCode, Message: status.Message}
	}
	return res, nil
}

// MergePatch applies a JSON merge patch to the resource at path.
func (c *Client) MergePatch(ctx context.Context, path string, patch any) error {
	body, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	res, err := c.do(ctx, http.MethodPatch, path, nil, "application/merge-patch+json", body)
	if err != nil {
		return err
	}
	return res.Body.Close()
}
