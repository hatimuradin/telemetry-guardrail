package events

import (
	"context"
	"log"
	"telemetry/internal/platform/storage"
)

// TelemetryRepo defines interface for event persistence
type TelemetryRepo interface {
	Save(evt *TelemetryEvent) error
}

// PostgresRepo implements TelemetryRepo using storage.PostgresRepo
type PostgresRepo struct {
	db *storage.PostgresRepo // use generic storage repo
}

func NewPostgresRepo(db *storage.PostgresRepo) *PostgresRepo {
	return &PostgresRepo{db: db}
}

// Save persists the event
func (r *PostgresRepo) Save(evt *TelemetryEvent) error {
	_, err := r.db.DB.Exec(context.Background(),
		`INSERT INTO events (event_id, service_id, payload, created_at)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (event_id) DO NOTHING`,
		evt.EventID,
		evt.ServiceID,
		evt,
		evt.TS,
	)
	if err != nil {
		log.Printf("postgres insert error: %v", err)
	}
	return err
}
