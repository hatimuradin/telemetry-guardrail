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
	ctx := context.Background()

	_, err := r.db.DB.Exec(ctx,
		`INSERT INTO events (event_id, service_id, payload, created_at)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (event_id) DO NOTHING`,
		evt.EventID,
		evt.ServiceID,
		evt,
		evt.TS,
	)
	if err != nil {
		log.Printf("insert event error: %v", err)
		return err
	}

	windows := []int{5, 10, 15} // number of latest events to consider
	type Agg struct {
		P95MS   float64
		ErrRate float64
		RPS     float64
	}
	agg := make(map[int]Agg)

	for _, n := range windows {
		row := r.db.DB.QueryRow(ctx, fmt.Sprintf(`
			SELECT 
				AVG((payload->'metrics'->>'p95_ms')::numeric) AS avg_p95,
				AVG((payload->'metrics'->>'err_rate')::numeric) AS avg_err,
				AVG((payload->'metrics'->>'rps')::numeric) AS avg_rps
			FROM (
				SELECT payload
				FROM events
				WHERE service_id = $1
				ORDER BY created_at DESC
				LIMIT %d
			) sub
		`, n), evt.ServiceID)

		var a Agg
		if err := row.Scan(&a.P95MS, &a.ErrRate, &a.RPS); err != nil {
			log.Printf("aggregate %d error: %v", n, err)
			continue
		}
		agg[n] = a
	}

	_, err = r.db.DB.Exec(ctx,
		`INSERT INTO services (
			service_id, ts, p95_ms, err_rate, rps, region, version,
			p95_ms_5, p95_ms_10, p95_ms_15,
			err_rate_5, err_rate_10, err_rate_15,
			rps_5, rps_10, rps_15
		) VALUES ($1,$2,$3,$4,$5,$6,$7,
		          $8,$9,$10,
		          $11,$12,$13,
		          $14,$15,$16)
		ON CONFLICT (service_id, ts) DO UPDATE SET
			ts = EXCLUDED.ts,
			p95_ms = EXCLUDED.p95_ms,
			err_rate = EXCLUDED.err_rate,
			rps = EXCLUDED.rps,
			region = EXCLUDED.region,
			version = EXCLUDED.version,
			p95_ms_5 = EXCLUDED.p95_ms_5,
			p95_ms_10 = EXCLUDED.p95_ms_10,
			p95_ms_15 = EXCLUDED.p95_ms_15,
			err_rate_5 = EXCLUDED.err_rate_5,
			err_rate_10 = EXCLUDED.err_rate_10,
			err_rate_15 = EXCLUDED.err_rate_15,
			rps_5 = EXCLUDED.rps_5,
			rps_10 = EXCLUDED.rps_10,
			rps_15 = EXCLUDED.rps_15`,
		evt.ServiceID,
		evt.TS,
		evt.Metrics.P95MS,
		evt.Metrics.ErrRate,
		evt.Metrics.RPS,
		evt.Tags.Region,
		evt.Tags.Version,
		agg[5].P95MS, agg[10].P95MS, agg[15].P95MS,
		agg[5].ErrRate, agg[10].ErrRate, agg[15].ErrRate,
		agg[5].RPS, agg[10].RPS, agg[15].RPS,
	)
	if err != nil {
		log.Printf("postgres update error: %v", err)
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
