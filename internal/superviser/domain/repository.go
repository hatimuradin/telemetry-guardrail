package domain

import (
	"context"
	"telemetry/internal/platform/storage"
)

type SupervisorRepo struct {
	db *storage.PostgresRepo // use generic storage repo
}

func NewSupervisorRepo(db *storage.PostgresRepo) *SupervisorRepo {
	return &SupervisorRepo{db: db}
}

type ServiceStatus struct {
	ServiceID string
	Status    string
}

func (r *SupervisorRepo) MarkPause(ctx context.Context, serviceID string, reason string) error {
	_, err := r.db.DB.Exec(ctx,
		`UPDATE services SET status='PAUSED' WHERE service_id=$1`,
		serviceID)
	return err
}

func (r *SupervisorRepo) MarkResume(ctx context.Context, serviceID string) error {
	_, err := r.db.DB.Exec(ctx,
		`UPDATE services SET status='RUNNING' WHERE service_id=$1`,
		serviceID)
	return err
}

func (r *SupervisorRepo) GetAllServices(ctx context.Context) ([]string, error) {
	rows, err := r.db.DB.Query(ctx, `SELECT service_id FROM services`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func (r *SupervisorRepo) GetStatus(ctx context.Context, serviceID string) (string, error) {
	var status string
	err := r.db.DB.QueryRow(ctx,
		`SELECT status FROM services WHERE service_id=$1`,
		serviceID).Scan(&status)

	return status, err
}
