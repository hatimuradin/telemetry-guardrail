package domain

import (
	"context"
	"telemetry/internal/platform/storage"
	"time"
)

// PolicyConfig holds anomaly thresholds and parameters
type PolicyConfig struct {
	Threshold float64 `json:"threshold"`
	N         int     `json:"n"` // consecutive windows before PAUSE
	M         int     `json:"m"` // consecutive windows for RESUME
}

// Alert represents an anomaly alert
type Alert struct {
	ServiceID string
	Reason    string
	Score     float64
	Timestamp time.Time
}

// PolicyRepo handles storage and retrieval of policy configs and alerts
type PolicyRepo struct {
	db *storage.PostgresRepo // use generic storage repo
}

// NewPolicyRepo creates a new PolicyRepo
func NewPolicyRepo(db *storage.PostgresRepo) *PolicyRepo {
	return &PolicyRepo{db: db}
}

// GetConfig retrieves the current policy configuration
func (r *PolicyRepo) GetConfig() (*PolicyConfig, error) {
	cfg := &PolicyConfig{}
	err := r.db.DB.QueryRow(context.Background(),
		`SELECT threshold, n, m FROM policy_config LIMIT 1`).Scan(&cfg.Threshold, &cfg.N, &cfg.M)
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

// UpdateConfig updates policy configuration (thresholds & M/N)
func (r *PolicyRepo) UpdateConfig(cfg *PolicyConfig) error {
	// Upsert (insert if not exists)
	_, err := r.db.DB.Exec(context.Background(),
		`INSERT INTO policy_config (threshold, n, m)
         VALUES ($1, $2, $3)
         ON CONFLICT (id) DO UPDATE SET threshold = $1, n = $2, m = $3`,
		cfg.Threshold, cfg.N, cfg.M,
	)
	return err
}

// SaveAlert stores a new anomaly alert
func (r *PolicyRepo) SaveAlert(alert *Alert) error {
	_, err := r.db.DB.Exec(context.Background(),
		`INSERT INTO policy_alerts (service_id, reason, score, ts)
         VALUES ($1, $2, $3, $4)`,
		alert.ServiceID, alert.Reason, alert.Score, alert.Timestamp,
	)
	return err
}

// ListAlerts retrieves the most recent alerts, limited by `limit`
func (r *PolicyRepo) ListAlerts(limit int) ([]Alert, error) {
	rows, err := r.db.DB.Query(context.Background(),
		`SELECT service_id, reason, score, ts
         FROM policy_alerts
         ORDER BY ts DESC
         LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	alerts := []Alert{}
	for rows.Next() {
		var a Alert
		if err := rows.Scan(&a.ServiceID, &a.Reason, &a.Score, &a.Timestamp); err != nil {
			return nil, err
		}
		alerts = append(alerts, a)
	}
	return alerts, nil
}

// func (r *PolicyRepo) GetRecentEvents(ctx context.Context, serviceID string, windowCount int) ([]domain.TelemetryEvent, error) {
// 	query := `
//         SELECT service_id, payload, created_at
//         FROM (
//             SELECT *,
//                 ROW_NUMBER() OVER (PARTITION BY service_id ORDER BY created_at DESC) AS rn
//             FROM events
//             WHERE service_id = $2
//         ) sub
//         WHERE rn <= $1
//         ORDER BY created_at ASC
//     `

// 	rows, err := r.db.DB.Query(ctx, query, windowCount, serviceID)
// 	if err != nil {
// 		return nil, err
// 	}
// 	defer rows.Close()

// 	var events []domain.TelemetryEvent

// 	for rows.Next() {
// 		var (
// 			svcID      string
// 			payloadRaw []byte
// 			ts         time.Time
// 		)

// 		if err := rows.Scan(&svcID, &payloadRaw, &ts); err != nil {
// 			return nil, err
// 		}

// 		var evt domain.TelemetryEvent
// 		if err := json.Unmarshal(payloadRaw, &evt); err != nil {
// 			return nil, err
// 		}

// 		evt.ServiceID = svcID
// 		evt.TS = ts

// 		events = append(events, evt)
// 	}

// 	return events, rows.Err()
// }

// GetAllServiceIDs fetches all distinct service IDs from the read model table
func (r *PolicyRepo) GetAllServiceIDs(ctx context.Context) ([]string, error) {
	query := `SELECT DISTINCT service_id FROM services`

	rows, err := r.db.DB.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var serviceIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		serviceIDs = append(serviceIDs, id)
	}

	return serviceIDs, rows.Err()
}

func (r *PolicyRepo) GetStatusByServiceID(ctx context.Context, serviceID string) (string, error) {
	query := `SELECT status FROM services WHERE service_id = $1 LIMIT 1`

	var status string
	err := r.db.DB.QueryRow(ctx, query, serviceID).Scan(&status)
	if err != nil {
		return "", err
	}

	return status, nil
}
