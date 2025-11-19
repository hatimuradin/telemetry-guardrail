package domain

import (
	"encoding/json"
	"errors"
	"time"
)

type TelemetryEvent struct {
	EventID   string          `json:"event_id"`
	ServiceID string          `json:"service_id"`
	TS        time.Time       `json:"ts"`
	Metrics   Metrics         `json:"metrics"`
	Tags      Tags            `json:"tags"`
	Raw       json.RawMessage `json:"-"`
}

type Metrics struct {
	P95MS   float64 `json:"p95_ms"`
	ErrRate float64 `json:"err_rate"`
	RPS     int     `json:"rps"`
}

type Tags struct {
	Region  string `json:"region"`
	Version string `json:"version"`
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
