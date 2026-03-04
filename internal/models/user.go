package models

import (
	"Event-driven-notification-system/internal/utils"
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type User struct {
	ID        uuid.UUID `json:"id"`
	Email     string    `json:"email" binding:"required"`
	Password  string    `json:"-" binding:"required"`
	CreatedAt time.Time `json:"created_at"`
}

func (u *User) SaveUser(ctx context.Context, tx pgx.Tx) error {
	u.ID = uuid.New()

	query := `INSERT INTO users (id, email, password) VALUES ($1, $2, $3) RETURNING created_at`

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	hashedPswd, err := utils.HashPassword(u.Password)
	if err != nil {
		return fmt.Errorf("failed to hash password: %w\n", err)
	}
	err = tx.QueryRow(ctx, query, u.ID, u.Email, hashedPswd).Scan(&u.CreatedAt)

	if err != nil {
		return fmt.Errorf("unable to save user: %w\n", err)
	}
	return nil
}
