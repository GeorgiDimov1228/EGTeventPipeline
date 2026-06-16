// Package config holds the configuration helpers and defaults shared by both
// services, so the producer and consumer agree on the values they must not let
// drift apart — the Kafka topic above all (write to one, read from another, and
// events silently go nowhere).
package config

import (
	"cmp"
	"os"
	"strings"
)

// Defaults shared by service-a (producer) and service-b (consumer); unexported so
// Brokers/Topic are the only way both binaries read them — a single source of truth.
const (
	defaultBrokers = "localhost:9094"
	defaultTopic   = "events"
)

// Env returns the value of environment variable k, or def when k is unset or empty.
func Env(k, def string) string {
	return cmp.Or(os.Getenv(k), def)
}

// Brokers returns the Kafka broker list from KAFKA_BROKERS (comma-separated), or the
// shared default. Both services call this so they can't target different brokers.
func Brokers() []string {
	return strings.Split(Env("KAFKA_BROKERS", defaultBrokers), ",")
}

// Topic returns the Kafka topic from KAFKA_TOPIC, or the shared default — the one
// value the producer and consumer must agree on.
func Topic() string {
	return Env("KAFKA_TOPIC", defaultTopic)
}
