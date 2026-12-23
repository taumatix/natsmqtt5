// Package rules is an [auth.Authorizer] driven by a rules file: which topics each identity may
// publish to and subscribe to, and which Client Identifiers it may use.
//
// # The file
//
// Blank lines and lines starting with # are skipped. A block starts with an identity line and
// runs until the next one:
//
//	identity bridge-hq
//	  publish    bridge/%u/#
//	  subscribe  commands/%c/+  shared/#
//	  readwrite  telemetry/%u/#
//	  clientid   bridge-hq-  homeassistant_
//	  clientid-exact  hq-main
//
//	identity *
//	  subscribe  announcements/#
//
// The identity is what authentication produced: the user name of a password user, or the Common
// Name (else the first DNS name) of a client certificate. It is compared byte for byte; "@" and
// "." mean nothing. An unquoted * makes the block apply to every identity. A name with spaces is written in
// double quotes ("Home Assistant"); a quoted "*" is the literal name, not the wildcard.
//
// publish, subscribe and readwrite take one or more topic filters. %u stands for the identity, %c
// for the Client Identifier and %% for a %. A rule whose %u or %c value is empty or holds a '+',
// '#' or '/' grants nothing, so a client cannot pick an identifier that widens its own rule.
//
// Anything not granted is denied. The grants of an identity's own block and of the * block add up;
// there is no deny rule.
//
// # Matching
//
// A publish is allowed when its Topic Name matches a granted filter by the rules of MQTT 5.0
// section 4.7. A subscribe is allowed when a granted filter covers the requested one: every Topic
// Name the requested filter could match must also match the granted one. "sensors/#" covers
// "sensors/a/+" and "sensors"; "sensors/+" does not cover "sensors/#". A $share/name/ prefix is
// removed first and the filter under it is checked.
//
// # Client Identifiers
//
// clientid lists prefixes and clientid-exact whole identifiers an identity may use. %u is the
// identity there. When the identity's block or the * block has either, they replace the default
// (the identity itself, or the identity and a '-' and a suffix); write "clientid %u-" and
// "clientid-exact %u" to keep it.
package rules
