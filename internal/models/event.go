package models

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Event struct {
	ID          uuid.UUID `json:"id"`
	Type        string    `json:"type"`
	Payload     []byte    `json:"payload"`
	Status      string    `json:"status"`
	RetryCount  int       `json:"retry_count"`
	NextRetryAt time.Time `json:"next_retry_at"`
	CreatedAt   time.Time `json:"created_at"`
}

func (e *Event) SaveEvent(ctx context.Context, tx pgx.Tx) error {
	e.ID = uuid.New()
	query := `INSERT INTO events (id, type, payload, status, retry_count, next_retry_at) VALUES ($1, $2, $3, $4, $5, $6) RETURNING created_at`

	err := tx.QueryRow(ctx, query, e.ID, e.Type, e.Payload, e.Status, e.RetryCount, e.NextRetryAt).Scan(&e.CreatedAt)
	if err != nil {
		return fmt.Errorf("failed to save event: %v\n", err)
	}
	return nil
}
