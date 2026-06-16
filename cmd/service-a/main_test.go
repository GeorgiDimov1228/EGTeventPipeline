package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/segmentio/kafka-go"
)

// fakePublisher records what would be sent to Kafka, so we can assert the handler
// publishes on the happy path and never publishes on a validation failure.
type fakePublisher struct{ msgs []kafka.Message }

func (f *fakePublisher) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	f.msgs = append(f.msgs, msgs...)
	return nil
}

func TestHandleEvents(t *testing.T) {
	const valid = `{"event_id":"550e8400-e29b-41d4-a716-446655440000","event_type":"user.signup","source":"auth","payload":{"k":"v"},"occurred_at":"2026-05-27T10:00:00Z"}`

	// validExtra carries an extra top-level field; the handler must forward the raw
	// body verbatim (a re-marshal would strip "note"), so it locks in raw passthrough.
	const validExtra = `{"event_id":"550e8400-e29b-41d4-a716-446655440000","event_type":"user.signup","source":"auth","payload":{"k":"v"},"occurred_at":"2026-05-27T10:00:00Z","note":"keep-me"}`

	tests := []struct {
		name          string
		body          string
		wantStatus    int
		wantPublished int
		wantKey       string // partition key (event source) when published
	}{
		{"valid -> 202 + published", valid, http.StatusAccepted, 1, "auth"},
		{"valid + extra field forwarded verbatim", validExtra, http.StatusAccepted, 1, "auth"},
		{"bad uuid -> 400", `{"event_id":"x","event_type":"t","source":"s","payload":{},"occurred_at":"2026-05-27T10:00:00Z"}`, http.StatusBadRequest, 0, ""},
		{"missing field -> 400", `{"event_id":"550e8400-e29b-41d4-a716-446655440000","event_type":"","source":"s","payload":{},"occurred_at":"2026-05-27T10:00:00Z"}`, http.StatusBadRequest, 0, ""},
		{"malformed json -> 400", `{not json`, http.StatusBadRequest, 0, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pub := &fakePublisher{}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(tt.body))

			handleEvents(pub).ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tt.wantStatus, strings.TrimSpace(rec.Body.String()))
			}
			if len(pub.msgs) != tt.wantPublished {
				t.Fatalf("published %d messages, want %d", len(pub.msgs), tt.wantPublished)
			}
			if tt.wantPublished == 1 {
				if got := string(pub.msgs[0].Value); got != tt.body {
					t.Errorf("published Value = %q, want raw request body %q", got, tt.body)
				}
				if got := string(pub.msgs[0].Key); got != tt.wantKey {
					t.Errorf("published Key = %q, want %q", got, tt.wantKey)
				}
			}
		})
	}
}
