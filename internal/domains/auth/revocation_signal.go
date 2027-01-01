package auth

import "sync"

// Revocation tells the broker that the credential a connection was accepted with
// has been withdrawn. An Authenticator that can withdraw one puts it in
// AuthResult.Revocation; the broker then disconnects the client with 0x87 (Not
// authorized) and discards its Will Message.
//
// Carrying it in the result, rather than asking the broker to disconnect an
// identity, leaves no window: a credential withdrawn while its CONNECT is still
// being processed closes the connection as soon as it is set up.
type Revocation struct {
	once       sync.Once
	done       chan struct{}
	endSession bool
}

// NewRevocation returns a Revocation that has not happened.
func NewRevocation() *Revocation { return &Revocation{done: make(chan struct{})} }

// Revoke withdraws the credential. endSession also discards the Session State,
// for an identity that no longer exists. Only the first call has an effect.
func (r *Revocation) Revoke(endSession bool) {
	r.once.Do(func() {
		r.endSession = endSession
		close(r.done)
	})
}

// Done is closed once the credential is withdrawn.
func (r *Revocation) Done() <-chan struct{} { return r.done }

// Revoked reports whether the credential has been withdrawn, and whether the
// session goes with it.
func (r *Revocation) Revoked() (revoked, endSession bool) {
	if r == nil {
		return false, false
	}
	select {
	case <-r.done:
		return true, r.endSession
	default:
		return false, false
	}
}
