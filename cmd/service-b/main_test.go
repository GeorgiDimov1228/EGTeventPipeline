package main

import (
	"errors"
	"testing"
	"time"
)

// fakeRow implements the scannable interface, filling Scan's destinations so we can
// unit-test scanEvent's row -> proto mapping without a real database.
type fakeRow struct {
	eventID, eventType, source string
	payload                    []byte
	occurredAt, ingestedAt     time.Time
	err                        error
}

func (f fakeRow) Scan(dest ...any) error {
	if f.err != nil {
		return f.err
	}
	*dest[0].(*string) = f.eventID
	*dest[1].(*string) = f.eventType
	*dest[2].(*string) = f.source
	*dest[3].(*[]byte) = f.payload
	*dest[4].(*time.Time) = f.occurredAt
	*dest[5].(*time.Time) = f.ingestedAt
	return nil
}

func TestScanEvent(t *testing.T) {
	got, err := scanEvent(fakeRow{
		eventID:    "550e8400-e29b-41d4-a716-446655440000",
		eventType:  "user.signup",
		source:     "auth",
		payload:    []byte(`{"k":"v"}`),
		occurredAt: time.Date(2026, 5, 27, 10, 0, 0, 0, time.UTC),
		ingestedAt: time.Date(2026, 5, 27, 9, 40, 12, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.EventId != "550e8400-e29b-41d4-a716-446655440000" {
		t.Errorf("event_id = %q", got.EventId)
	}
	if got.Payload != `{"k":"v"}` { // jsonb bytes -> string, passed through unchanged
		t.Errorf("payload = %q", got.Payload)
	}
	if got.OccurredAt != "2026-05-27T10:00:00Z" { // time.Time -> RFC3339
		t.Errorf("occurred_at = %q", got.OccurredAt)
	}
	if got.IngestedAt != "2026-05-27T09:40:12Z" {
		t.Errorf("ingested_at = %q", got.IngestedAt)
	}
}

func TestScanEventError(t *testing.T) {
	if _, err := scanEvent(fakeRow{err: errors.New("scan failed")}); err == nil {
		t.Fatal("expected scan error to propagate")
	}
}
