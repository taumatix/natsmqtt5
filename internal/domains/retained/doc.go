// Package retained keeps the retained message of each topic
// (MQTT-5.0 §3.3.1.3) in a JetStream stream holding one message per subject,
// mirrored in memory so that a Topic Filter is matched without a round trip.
package retained
