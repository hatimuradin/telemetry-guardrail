package events

import (
	"log"
)

// EventService handles business logic for telemetry events
type EventService struct {
	repo TelemetryRepo
}

// NewEventService constructor
func NewEventService(r TelemetryRepo) *EventService {
	return &EventService{repo: r}
}

// HandleEvent parses raw JSON and persists the event
func (s *EventService) HandleEvent(raw []byte) {
	evt, err := ParseTelemetryJSON(raw)
	if err != nil {
		log.Printf("failed to parse event: %v", err)
		return
	}

	if err := s.repo.Save(evt); err != nil {
		log.Printf("failed to save event: %v", err)
		return
	}

	log.Printf("Event persisted: event_id=%s service_id=%s", evt.EventID, evt.ServiceID)
}
