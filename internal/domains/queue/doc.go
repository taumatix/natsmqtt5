// Package queue is the offline queue: the JetStream stream that keeps QoS 1 and
// QoS 2 messages, reading it back in order, and the durable consumers and
// membership records behind shared subscriptions (MQTT-5.0 §4.8.2). It knows
// nothing of connections or sessions; deciding what to replay to whom is the
// broker's job.
package queue
