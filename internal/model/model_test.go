package model

import (
	"encoding/json"
	"testing"
	"time"
)

func TestStableDeliveryIDAndEnvelope(t *testing.T) {
	event := Event{
		ID: "evt_123", Topic: "order.created", Generation: 2,
		CreatedAtMS: time.Date(2026, 7, 30, 5, 0, 0, 0, time.UTC).UnixMilli(),
		Payload:     json.RawMessage(`{"order_id":"order_456"}`),
		CommandID:   "cmd_123", CorrelationID: "flow_123", CausationID: "cmd_123",
	}
	if event.DeliveryID() != "evt_123:2" {
		t.Fatal(event.DeliveryID())
	}
	first, _ := json.Marshal(event.Envelope())
	second, _ := json.Marshal(event.Envelope())
	if string(first) != string(second) {
		t.Fatal("envelope is not stable")
	}
	if string(event.Envelope().Payload) != `{"order_id":"order_456"}` {
		t.Fatal("payload was not embedded as JSON")
	}
	if event.Envelope().CommandID != "cmd_123" || event.Envelope().CorrelationID != "flow_123" {
		t.Fatal("correlation metadata was not embedded")
	}
}
