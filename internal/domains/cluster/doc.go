// Package cluster holds what the brokers sharing a NATS server agree on: how one
// of them is asked whether it is alive, and how a Client Identifier is written
// as a key-value key. Brokers of different releases run side by side during an
// upgrade, so nothing here may change meaning.
package cluster
