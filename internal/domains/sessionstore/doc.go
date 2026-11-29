// Package sessionstore keeps session state in a JetStream key-value bucket, so
// that a session survives its broker and can move to another: the record
// format, claiming and releasing a record by compare-and-swap, the payloads too
// large for a record, and ending the sessions of brokers that have died.
//
// The record format is read by brokers of other releases: fields are only ever
// added.
package sessionstore
