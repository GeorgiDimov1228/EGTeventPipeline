package event

import (
	"encoding/json"
	"testing"
	"time"
)

// valid returns an event that passes Validate; each test mutates one field.
func valid() Event {
	return Event{
		EventID:    "550e8400-e29b-41d4-a716-446655440000",
		EventType:  "user.signup",
		Source:     "auth-service",
		Payload:    json.RawMessage(`{"email":"player@example.com"}`),
		OccurredAt: time.Now(),
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Event)
		wantErr bool
	}{
		{"valid", func(*Event) {}, false},
		{"bad uuid", func(e *Event) { e.EventID = "not-a-uuid" }, true},
		{"empty event_id", func(e *Event) { e.EventID = "" }, true},
		{"empty event_type", func(e *Event) { e.EventType = "" }, true},
		{"empty source", func(e *Event) { e.Source = "" }, true},
		{"nil payload", func(e *Event) { e.Payload = nil }, true},
		{"malformed payload", func(e *Event) { e.Payload = json.RawMessage(`{bad`) }, true},
		{"null payload", func(e *Event) { e.Payload = json.RawMessage(`null`) }, true},
		{"zero occurred_at", func(e *Event) { e.OccurredAt = time.Time{} }, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := valid()
			tt.mutate(&e)
			if err := e.Validate(); (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
