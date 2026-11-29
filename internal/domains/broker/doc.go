// Package broker is the MQTT version 5.0 protocol engine of natsmqtt5: the
// connections, the sessions, and how messages move between them and NATS.
//
// It is the one package that puts the others together; docs/ARCHITECTURE.md
// draws the whole. It is a NATS client, not a fork of nats-server: topics become
// subjects, subscriptions become NATS subscriptions, and what has to outlive a
// connection goes to JetStream through the queue, retained, sessionstore and
// willstore packages.
//
// # The three types
//
// Broker is the process: its listeners, its NATS connection and stores, and the
// sessions it holds. A conn is one network connection and what MQTT scopes to
// it. A session is MQTT's Session State (§4.1), which can outlive a conn.
//
// Broker.mu, session.mu, session.persistMu and session.cursorMu guard them.
// session.persistMu is taken before session.mu; session.cursorMu is taken before
// the connection's locks and before session.mu. Read the comment on a field
// before using it from another goroutine.
//
// # Where to look
//
// Files are grouped by prefix:
//
//	broker.go, options.go  start-up, shutdown, settings
//	conn*.go               one connection: handshake, packet handlers, aliases
//	delivery.go            a message on its way to a client
//	session*.go            session state: subscriptions, in-flight, Will, record
//	replay*.go             what a client is sent for the time it was away or behind
//	shared*.go             shared subscriptions
//	nats*.go               the NATS side: reconnects, routes, plain publishes
//	websocket.go           MQTT over WebSocket
//
// Section numbers refer to the OASIS MQTT v5.0 Standard of 07 March 2019.
//
// # Tests
//
// Most tests here are end to end: an embedded nats-server, a broker, and a
// client over a real socket (harness_test.go). They are in package broker_test.
// A test in package broker looks inside the engine; export_test.go holds the
// seams that let an external test pause it at one instant.
package broker
