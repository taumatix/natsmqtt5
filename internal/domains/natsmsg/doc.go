// Package natsmsg maps an MQTT Application Message onto a NATS message and back:
// the Mqtt5-* headers, the message id that ties a live copy to its stored one,
// and the Message Expiry Interval arithmetic (MQTT-5.0 §3.3.2.3.3).
//
// The header names are a contract between brokers sharing a NATS server and with
// plain NATS clients: adding one is fine, renaming one is not.
package natsmsg
