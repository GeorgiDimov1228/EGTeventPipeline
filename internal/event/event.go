// Package event defines the event envelope shared by the ingestion and consumer
// services plus its validation rules. Keeping it in one place means producer and
// consumer agree on the wire format and validate identically (single source of truth).
package event

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Event is a CloudEvents-style envelope: a generic wrapper around any domain
// payload. The five fields below are the client-supplied POST /events body; the
// server assigns ingested_at on write (event time vs. ingestion time).
type Event struct {
	EventID    string          `json:"event_id"`    // UUID, primary key (client-supplied -> idempotency)
	EventType  string          `json:"event_type"`  // e.g. "user.signup"
	Source     string          `json:"source"`      // emitting system, e.g. "auth-service"
	Payload    json.RawMessage `json:"payload"`     // arbitrary JSON domain data
	OccurredAt time.Time       `json:"occurred_at"` // when the event happened (RFC3339)
}

// Validate enforces "all fields required". Returned messages are surfaced verbatim
// as the HTTP 400 body, so they double as the API's error text.
func (e Event) Validate() error {
	if _, err := uuid.Parse(e.EventID); err != nil {
		return errors.New("event_id is required and must be a valid UUID")
	}
	if e.EventType == "" {
		return errors.New("event_type is required")
	}
	if e.Source == "" {
		return errors.New("source is required")
	}
	if !json.Valid(e.Payload) || string(e.Payload) == "null" { // json.Valid is already false for empty/nil
		return errors.New("payload is required and must be valid JSON")
	}
	if e.OccurredAt.IsZero() {
		return errors.New("occurred_at is required (RFC3339 timestamp)")
	}
	return nil
}
