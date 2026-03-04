package services

import (
	"Event-driven-notification-system/internal/db"
	"Event-driven-notification-system/internal/models"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type UserRegisteredPayload struct {
	UserID uuid.UUID `json:"user_id"`
	Email  string    `json:"email"`
}

func SignupUser(ctx context.Context, email, password string) (*models.User, error) {

	tx, err := db.DB.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %v\n", err)
	}
	defer tx.Rollback(ctx)

	user := &models.User{
		ID:       uuid.New(),
		Email:    email,
		Password: password,
	}

	if err = user.SaveUser(ctx, tx); err != nil {
		return nil, fmt.Errorf("failed to save user: %v\n", err)
	}
	payload := UserRegisteredPayload{
		UserID: user.ID,
		Email:  email,
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal payload: %v\n", err)
	}
	event := &models.Event{
		ID:          uuid.New(),
		Type:        "user.registered",
		Payload:     payloadBytes,
		Status:      "pending",
		RetryCount:  0,
		NextRetryAt: time.Now(),
	}
	if err = event.SaveEvent(ctx, tx); err != nil {
		return nil, fmt.Errorf("failed to save event: %v\n", err)
	}

	if err = tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %v\n", err)
	}
	return user, nil
}
