package model

import (
	"encoding/json"
	"fmt"
	"time"
)

const (
	StatusPending    = "pending"
	StatusProcessing = "processing"
	StatusDelivered  = "delivered"
	StatusDead       = "dead"
)

type Event struct {
	ID             string          `json:"id"`
	Topic          string          `json:"topic"`
	Destination    string          `json:"destination"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	Status         string          `json:"status"`
	Generation     int             `json:"generation"`
	Attempts       int             `json:"attempts"`
	CreatedAtMS    int64           `json:"created_at_ms"`
	AvailableAtMS  int64           `json:"available_at_ms"`
	LeaseOwner     *string         `json:"lease_owner,omitempty"`
	LeaseUntilMS   *int64          `json:"lease_until_ms,omitempty"`
	DeliveredAtMS  *int64          `json:"delivered_at_ms,omitempty"`
	LastHTTPStatus *int            `json:"last_http_status,omitempty"`
	LastErrorCode  *string         `json:"last_error_code,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	CommandID      string          `json:"command_id,omitempty"`
	CorrelationID  string          `json:"correlation_id,omitempty"`
	CausationID    string          `json:"causation_id,omitempty"`
	UpdatedAtMS    int64           `json:"updated_at_ms"`
}

func (e Event) DeliveryID() string {
	return fmt.Sprintf("%s:%d", e.ID, e.Generation)
}

type Envelope struct {
	EventID       string          `json:"event_id"`
	DeliveryID    string          `json:"delivery_id"`
	Generation    int             `json:"generation"`
	Topic         string          `json:"topic"`
	CreatedAt     string          `json:"created_at"`
	Payload       json.RawMessage `json:"payload"`
	CommandID     string          `json:"command_id,omitempty"`
	CorrelationID string          `json:"correlation_id,omitempty"`
	CausationID   string          `json:"causation_id,omitempty"`
}

func (e Event) Envelope() Envelope {
	return Envelope{
		EventID: e.ID, DeliveryID: e.DeliveryID(), Generation: e.Generation,
		Topic: e.Topic, CreatedAt: time.UnixMilli(e.CreatedAtMS).UTC().Format(time.RFC3339Nano),
		Payload: e.Payload, CommandID: e.CommandID, CorrelationID: e.CorrelationID,
		CausationID: e.CausationID,
	}
}

type Attempt struct {
	ID           int64   `json:"id"`
	EventID      string  `json:"event_id"`
	Generation   int     `json:"generation"`
	Attempt      int     `json:"attempt"`
	Destination  string  `json:"destination"`
	StartedAtMS  int64   `json:"started_at_ms"`
	FinishedAtMS int64   `json:"finished_at_ms"`
	DurationMS   int64   `json:"duration_ms"`
	Outcome      string  `json:"outcome"`
	HTTPStatus   *int    `json:"http_status,omitempty"`
	ErrorCode    *string `json:"error_code,omitempty"`
	ErrorMessage *string `json:"error_message,omitempty"`
}

type Finalize struct {
	EventID       string
	LeaseOwner    string
	Generation    int
	Attempt       int
	Destination   string
	StartedAtMS   int64
	FinishedAtMS  int64
	Outcome       string
	HTTPStatus    *int
	ErrorCode     *string
	ErrorMessage  *string
	NextAvailable int64
}

type Filter struct {
	Status, Destination, Topic string
	Limit                      int
}

type Counts struct {
	Pending, Processing, Delivered, Dead int64
	OldestPendingAgeSeconds              float64
}
