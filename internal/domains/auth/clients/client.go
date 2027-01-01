// Package clients holds the client definitions that change while the broker runs:
// who may connect (anonymously, with a password or with a certificate), under
// which Client Identifiers, and to which topics.
//
// Definitions come from sources (the admin API, Kubernetes resources). The
// [Registry] merges them with the password file and rules file and answers the
// broker's authentication and authorization questions.
package clients

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"golang.org/x/crypto/bcrypt"

	"github.com/taumatix/natsmqtt5/internal/domains/auth/rules"
)

const (
	// maxNameLen bounds a definition's name, which is the client's identity.
	maxNameLen = 128
	// maxBcryptCost bounds the work one CONNECT can be made to cost: each step
	// above it doubles the time, and a definition is written by an API caller.
	maxBcryptCost = 14
	maxListLen    = 256
)

// Client is one client definition.
type Client struct {
	// Name is the identity. A password client sends it as the User Name; a
	// certificate client's Common Name (else first DNS name) equals it.
	Name string `json:"name"`
	// UID names this incarnation of the definition: a client deleted and
	// created again has another, and inherits no session. The source sets it.
	UID string `json:"uid,omitempty"`
	// Disabled refuses the client without deleting its sessions.
	Disabled bool `json:"disabled,omitempty"`

	Password    *Password    `json:"password,omitempty"`
	Certificate *Certificate `json:"certificate,omitempty"`
	// Anonymous makes this the definition of clients that send no credential.
	Anonymous bool `json:"anonymous,omitempty"`

	ClientIDs ClientIDs `json:"clientIds,omitzero"`
	// Publish and Subscribe are topic filters, as in a rules file. Anything not
	// granted is denied.
	Publish   []string `json:"publish,omitempty"`
	Subscribe []string `json:"subscribe,omitempty"`
}

// Password is how a password client's password is checked. One field is set.
type Password struct {
	// Hash is a bcrypt hash.
	Hash string `json:"hash,omitempty"`
	// SHA256 is the digest of a password read from a Kubernetes Secret. It is
	// never serialised.
	SHA256 []byte `json:"-"`
}

// Certificate accepts a client certificate the listener verified whose identity
// is the definition's name.
type Certificate struct{}

// ClientIDs says which Client Identifiers the client may use. Empty means the
// name, or the name, a "-" and a suffix.
type ClientIDs struct {
	Prefixes []string `json:"prefixes,omitempty"`
	Exact    []string `json:"exact,omitempty"`
	// Any allows every identifier that no other definition or user owns.
	Any bool `json:"any,omitempty"`
}

// Validate reports whether the definition is well formed on its own.
func (c *Client) Validate() error {
	if err := ValidateName(c.Name); err != nil {
		return err
	}
	switch {
	case c.Anonymous && (c.Password != nil || c.Certificate != nil):
		return errors.New("an anonymous client has neither a password nor a certificate")
	case !c.Anonymous && c.Password == nil && c.Certificate == nil:
		return errors.New("set password, certificate or anonymous")
	}
	if p := c.Password; p != nil && len(p.SHA256) == 0 {
		cost, err := bcrypt.Cost([]byte(p.Hash))
		if err != nil {
			return errors.New("the password hash is not bcrypt")
		}
		if cost > maxBcryptCost {
			return fmt.Errorf("the bcrypt cost is %d, the most allowed is %d", cost, maxBcryptCost)
		}
	}
	if max(len(c.ClientIDs.Prefixes), len(c.ClientIDs.Exact), len(c.Publish), len(c.Subscribe)) > maxListLen {
		return fmt.Errorf("a list holds at most %d entries", maxListLen)
	}
	if c.ClientIDs.Any && len(c.ClientIDs.Prefixes)+len(c.ClientIDs.Exact) > 0 {
		return errors.New("clientIds.any does not go with prefixes or exact")
	}
	if slices.Contains(c.ClientIDs.Prefixes, "") || slices.Contains(c.ClientIDs.Exact, "") {
		return errors.New("an empty Client Identifier or prefix; use clientIds.any to allow every one")
	}
	return c.grants().Validate()
}

// ValidateName checks a definition's name. It goes into topic filters through
// %u and into Client Identifiers, so it holds no separator or wildcard.
func ValidateName(name string) error {
	switch {
	case name == "":
		return errors.New("the name is empty")
	case len(name) > maxNameLen:
		return fmt.Errorf("the name is longer than %d bytes", maxNameLen)
	case strings.ContainsAny(name, "/+#") || strings.ContainsFunc(name, unicode.IsControl):
		return errors.New("the name holds '/', '+', '#' or a control character")
	case name == "." || name == "..":
		return errors.New("the name is a path segment")
	}
	return nil
}

func (c *Client) grants() rules.Grants {
	return rules.Grants{Publish: c.Publish, Subscribe: c.Subscribe}
}

// idGrants is the identifiers the definition owns; none for ClientIDs.Any.
func (c *Client) idGrants() (prefixes, exacts []string) {
	switch {
	case c.ClientIDs.Any:
		return nil, nil
	case len(c.ClientIDs.Prefixes)+len(c.ClientIDs.Exact) == 0:
		return []string{c.Name + "-"}, []string{c.Name}
	}
	return c.ClientIDs.Prefixes, c.ClientIDs.Exact
}

// sameCredential reports whether a connection accepted under c would be accepted
// under o: what a change of forces the client to authenticate again.
func (c *Client) sameCredential(o *Client) bool {
	if c.Disabled != o.Disabled || c.Anonymous != o.Anonymous ||
		(c.Certificate == nil) != (o.Certificate == nil) || (c.Password == nil) != (o.Password == nil) {
		return false
	}
	if c.Password != nil && (c.Password.Hash != o.Password.Hash || !bytes.Equal(c.Password.SHA256, o.Password.SHA256)) {
		return false
	}
	// Narrowed identifiers cannot be applied to a connection that holds one.
	return c.ClientIDs.Any == o.ClientIDs.Any && slices.Equal(c.ClientIDs.Prefixes, o.ClientIDs.Prefixes) &&
		slices.Equal(c.ClientIDs.Exact, o.ClientIDs.Exact)
}

func (c *Client) samePermissions(o *Client) bool {
	return slices.Equal(c.Publish, o.Publish) && slices.Equal(c.Subscribe, o.Subscribe)
}
