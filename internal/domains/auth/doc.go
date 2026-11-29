// Package auth is the contract between the broker and whoever decides what a
// client may do: authentication at CONNECT (Authenticator), authorisation of
// publishes, subscriptions and Wills (Authorizer), and the enhanced
// authentication exchange of MQTT-5.0 §4.12 (Auther). It holds interfaces and
// their requests and results, and no policy.
//
// The command does not configure any of them yet (ROADMAP.md).
package auth
