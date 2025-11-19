package events

import (
	"encoding/json"
	"errors"
	"time"
)

type TelemetryEvent struct {
	EventID   string             `json:"event_id"`
	ServiceID string             `json:"service_id"`
	TS        time.Time          `json:"ts"`
	Metrics   map[string]float64 `json:"metrics"`
	Tags      map[string]string  `json:"tags"`
	Raw       json.RawMessage    `json:"-"`
}

func (e *TelemetryEvent) Validate() error {
	if e.ServiceID == "" {
		return errors.New("service_id required")
	}
	if e.TS.IsZero() {
		return errors.New("ts required")
	}
	// further checks optional
	return nil
}
