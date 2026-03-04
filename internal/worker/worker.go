package worker

import (
	"Event-driven-notification-system/internal/models"
	"Event-driven-notification-system/internal/payloads"
	"Event-driven-notification-system/internal/services"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Worker struct {
	db         *pgxpool.Pool
	httpClient *http.Client
	maxRetries int
}

func NewWorker(db *pgxpool.Pool) *Worker {
	return &Worker{db: db,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		maxRetries: 5,
	}
}

func (w *Worker) Start(ctx context.Context) {
	log.Println("worker loop started...")

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("worker received shutdown signal")
			return
		case <-ticker.C:
			err := w.processOne(ctx)
			if err != nil {
				log.Println("process one error:", err)
			}
		}
	}
}

func (w *Worker) processOne(ctx context.Context) error {

	event, err := w.claimEvent(ctx)
	if err != nil {
		return fmt.Errorf("claim event error: %v\n", err)
	}

	if event == nil {
		return nil
	}
	log.Printf("Claimed event ID=%s and Type=%s", event.ID, event.Type)

	if err := w.handleEvent(ctx, event); err != nil {
		log.Printf("Event failed ID=%s Error=%v\n", event.ID, err)
		return w.failEvent(ctx, event)
	}
	return w.completeEvent(ctx, event)
}

func (w *Worker) claimEvent(ctx context.Context) (*models.Event, error) {

	tx, err := w.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("error claiming event transaction: %v\n", err)
	}
	defer tx.Rollback(ctx)

	query := `SELECT id, type, payload, retry_count FROM events WHERE (status = 'pending' AND next_retry_at <= NOW()) OR (status = 'processing' AND processing_started_at < NOW() - interval '2 minutes') ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 1`
	var event models.Event
	err = tx.QueryRow(ctx, query).Scan(&event.ID, &event.Type, &event.Payload, &event.RetryCount)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	updateQuery := `UPDATE events SET status = 'processing', retry_count = retry_count + 1, processing_started_at = NOW(), updated_at = NOW() WHERE id = $1`
	_, err = tx.Exec(ctx, updateQuery, event.ID)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction error: %v\n", err)
	}

	return &event, nil
}

func (w *Worker) handleEvent(ctx context.Context, e *models.Event) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic recovered: %v", r)
		}
	}()

	log.Printf("Processing event ID=%s and Type=%s", e.ID, e.Type)

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	switch e.Type {

	case "user.registered":

		return w.handleUserCreated(ctx, e)

	case "email.send":
		return w.handleEmailSend(ctx, e)

	default:
		return fmt.Errorf("unknown event type: %s", e.Type)
	}
}

func (w *Worker) failEvent(ctx context.Context, e *models.Event) error {
	if e.RetryCount >= w.maxRetries {
		log.Printf("event permanently failed ID=%s", e.ID)

		query := `UPDATE events SET status = 'failed', updated_at = NOW() WHERE id = $1`
		_, err := w.db.Exec(ctx, query, e.ID)
		if err != nil {
			return fmt.Errorf("fail event error while event failed permanently: %v\n", err)
		}
	}

	delay := calculateBackoff(e.RetryCount)
	nextRetry := time.Now().Add(delay)
	log.Printf("Retrying event ID=%s after %v", e.ID, delay)

	query := `UPDATE events SET status = 'pending', next_retry_at = $2, updated_at = NOW() WHERE id = $1`

	_, err := w.db.Exec(ctx, query, e.ID, nextRetry)
	if err != nil {
		return fmt.Errorf("fail event error while updating status to pending again: %v\n", err)
	}
	return nil
}

func (w *Worker) completeEvent(ctx context.Context, e *models.Event) error {
	log.Printf("Event completed ID=%s", e.ID)

	query := `UPDATE events SET status = 'completed', updated_at = NOW() WHERE id = $1`

	_, err := w.db.Exec(ctx, query, e.ID)
	if err != nil {
		return fmt.Errorf("complete event error while update status to completed again: %v\n", err)
	}
	return nil
}

func calculateBackoff(retryCount int) time.Duration {
	delay := time.Duration(1<<retryCount) * time.Second

	maxDelay := 30 * time.Second
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}

func (w *Worker) handleUserCreated(ctx context.Context, e *models.Event) error {
	var payload services.UserRegisteredPayload

	if err := json.Unmarshal(e.Payload, &payload); err != nil {
		return fmt.Errorf("Invalid payload: %v\n", err)
	}
	log.Printf("Creating welcome flow for user %s", payload.UserID)
	if err := w.createWelcomeFlow(ctx, payload, e.ID); err != nil {
		return fmt.Errorf("welcome flow error creating user: %v\n", err)
	}
	return nil
}

func (w *Worker) createWelcomeFlow(ctx context.Context, payload services.UserRegisteredPayload, eventID uuid.UUID) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %v\n", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.example.com/welcome-flow", bytes.NewBuffer(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %v\n", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-key", eventID.String())

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("external call failed: %v\n", err)
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode >= 500:
		return fmt.Errorf("external service error: %v\n", resp.StatusCode)

	case resp.StatusCode >= 400:
		return fmt.Errorf("client side error: %v\n", resp.StatusCode)

	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	default:
		return fmt.Errorf("unexpected status code: %v\n", resp.StatusCode)

	}
}

func (w *Worker) handleEmailSend(ctx context.Context, e *models.Event) error {
	var payload payloads.EmailSendPayload

	if err := json.Unmarshal(e.Payload, &payload); err != nil {
		return fmt.Errorf("invalid email payload: %v\n", err)
	}

	if payload.To == "" || payload.Subject == "" || payload.Body == "" {
		return fmt.Errorf("missing required email fields")
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := w.SendEmail(ctx, payload, e.ID); err != nil {
		return fmt.Errorf("An error occured while sending email: %v\n", err)
	}
	return nil
}

func (w *Worker) SendEmail(ctx context.Context, payload payloads.EmailSendPayload, eventID uuid.UUID) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal email payload: %v\n", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.emailprovider.com/send", bytes.NewBuffer(body))
	if err != nil {
		return fmt.Errorf("failed to create email request: %v\n", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-key", eventID.String())

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("email provider unreachable: %v\n", err)
	}

	defer resp.Body.Close()

	switch {
	case resp.StatusCode >= 500:
		return fmt.Errorf("email provider error: %d\n", resp.StatusCode)

	case resp.StatusCode >= 400:
		return fmt.Errorf("invalid email: %d\n", resp.StatusCode)

	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil

	default:
		return fmt.Errorf("unexpected email response: %d\n", resp.StatusCode)
	}
}
