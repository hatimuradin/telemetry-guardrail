package domain

import (
	"context"
	"fmt"
	"log"
	"telemetry/internal/platform/storage"
	"time"
)

// TelemetryRepo defines interface for event persistence
type ServiceRepo interface {
	UpdateServiceState(evt *TelemetryEvent) error
}

// PostgresRepo implements TelemetryRepo using storage.PostgresRepo
type PostgresRepo struct {
	db *storage.PostgresRepo // use generic storage repo
}

func NewPostgresRepo(db *storage.PostgresRepo) *PostgresRepo {
	return &PostgresRepo{db: db}
}

type Service struct {
	ServiceID string    `json:"service_id"`
	TS        time.Time `json:"ts"`
	P95MS     float64   `json:"p95_ms"`
	ErrRate   float64   `json:"err_rate"`
	RPS       float64   `json:"rps"`
	Region    string    `json:"region"`
	Version   string    `json:"version"`
	Status    string    `json:"status"`
}

type ServiceFilters struct {
	Region  string
	Version string
	MinRPS  string
	MaxP95  string
	MinErr  string
	MaxErr  string
	FromTS  string
	ToTS    string
}

func (r *PostgresRepo) UpdateServiceState(evt *TelemetryEvent) error {
	_, err := r.db.DB.Exec(context.Background(),
		`INSERT INTO services (service_id, ts, p95_ms, err_rate, rps, region, version)
     VALUES ($1, $2, $3, $4, $5, $6, $7)
     ON CONFLICT (service_id) 
     DO UPDATE SET
        ts = EXCLUDED.ts,
        p95_ms = EXCLUDED.p95_ms,
        err_rate = EXCLUDED.err_rate,
        rps = EXCLUDED.rps,
        region = EXCLUDED.region,
        version = EXCLUDED.version`,
		evt.ServiceID,
		evt.TS,
		evt.Metrics.P95MS,
		evt.Metrics.ErrRate,
		evt.Metrics.RPS,
		evt.Tags.Region,
		evt.Tags.Version,
	)

	if err != nil {
		log.Printf("postgres insert error: %v", err)
	}
	return err
}

func (r *PostgresRepo) ListServices(limit, offset int, f ServiceFilters) ([]Service, int, error) {
	baseQuery := `SELECT service_id, ts, p95_ms, err_rate, rps, region, version FROM services WHERE 1=1`
	countQuery := `SELECT COUNT(*) FROM services WHERE 1=1`

	where := ""
	args := []interface{}{}

	if f.Region != "" {
		where += " AND region = $" + fmt.Sprint(len(args)+1)
		args = append(args, f.Region)
	}
	if f.Version != "" {
		where += " AND version = $" + fmt.Sprint(len(args)+1)
		args = append(args, f.Version)
	}
	if f.MinRPS != "" {
		where += " AND rps >= $" + fmt.Sprint(len(args)+1)
		args = append(args, f.MinRPS)
	}
	if f.MaxP95 != "" {
		where += " AND p95_ms <= $" + fmt.Sprint(len(args)+1)
		args = append(args, f.MaxP95)
	}
	if f.MinErr != "" {
		where += " AND err_rate >= $" + fmt.Sprint(len(args)+1)
		args = append(args, f.MinErr)
	}
	if f.MaxErr != "" {
		where += " AND err_rate <= $" + fmt.Sprint(len(args)+1)
		args = append(args, f.MaxErr)
	}
	if f.FromTS != "" {
		where += " AND ts >= $" + fmt.Sprint(len(args)+1)
		args = append(args, f.FromTS)
	}
	if f.ToTS != "" {
		where += " AND ts <= $" + fmt.Sprint(len(args)+1)
		args = append(args, f.ToTS)
	}

	// Final SELECT
	finalQuery := baseQuery + where +
		" ORDER BY ts DESC LIMIT $" + fmt.Sprint(len(args)+1) +
		" OFFSET $" + fmt.Sprint(len(args)+2)

	// Pagination args
	argsWithPagination := append(args, limit, offset)

	// Execute SELECT
	rows, err := r.db.DB.Query(context.Background(), finalQuery, argsWithPagination...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	services := []Service{}
	for rows.Next() {
		var s Service
		err := rows.Scan(
			&s.ServiceID,
			&s.TS,
			&s.P95MS,
			&s.ErrRate,
			&s.RPS,
			&s.Region,
			&s.Version,
		)
		if err != nil {
			return nil, 0, err
		}
		services = append(services, s)
	}

	// COUNT query (uses only filter args, no pagination)
	var total int
	err = r.db.DB.QueryRow(context.Background(), countQuery+where, args...).Scan(&total)
	if err != nil {
		return nil, 0, err
	}

	return services, total, nil
}

type ServiceDetailResponse struct {
	Service Service
	Events  []TelemetryEvent
}

func (r *PostgresRepo) GetServiceDetails(ctx context.Context, id string) (*ServiceDetailResponse, error) {

	// ---- fetch service row ----
	var s Service
	err := r.db.DB.QueryRow(ctx,
		`SELECT service_id, ts, p95_ms, err_rate, rps, region, version, status
         FROM services
         WHERE service_id = $1`,
		id,
	).Scan(
		&s.ServiceID, &s.TS, &s.P95MS, &s.ErrRate, &s.RPS,
		&s.Region, &s.Version, &s.Status,
	)
	if err != nil {
		return nil, err
	}

	// ---- fetch last 100 events ----
	rows, err := r.db.DB.Query(ctx,
		`SELECT event_id, service_id, payload, created_at
         FROM events
         WHERE service_id = $1
         ORDER BY created_at DESC
         LIMIT 100`,
		id,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := []TelemetryEvent{}
	for rows.Next() {
		var e TelemetryEvent
		err := rows.Scan(&e.EventID, &e.ServiceID, &e, &e.TS)
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}

	return &ServiceDetailResponse{
		Service: s,
		Events:  events,
	}, nil
}

func (r *PostgresRepo) GetHotServices(ctx context.Context, limit int) ([]Service, error) {
	rows, err := r.db.DB.Query(ctx,
		`
    	SELECT 
    	    service_id,
    	    p95_ms,
    	    err_rate,
    	    rps,
    	    status,
    	    region,
    	    version,
    	    (err_rate / NULLIF(p95_ms, 0)) AS hot_score
    	FROM services
    	WHERE ts > NOW() - INTERVAL '5 minutes'
    	ORDER BY hot_score DESC NULLS LAST
    	LIMIT $1
    	`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []Service
	for rows.Next() {
		var s Service
		var hotScore *float64

		if err := rows.Scan(
			&s.ServiceID,
			&s.P95MS,
			&s.ErrRate,
			&s.RPS,
			&s.Status,
			&s.Region,
			&s.Version,
			&hotScore,
		); err != nil {
			return nil, err
		}

		items = append(items, s)
	}

	return items, nil
}
