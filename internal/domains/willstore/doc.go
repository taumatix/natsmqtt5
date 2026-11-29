// Package willstore keeps the Will Message of each open connection in a
// JetStream key-value bucket, so that the Will of a broker that was killed is
// published by one that survived (MQTT-5.0 §3.1.2.5).
package willstore
