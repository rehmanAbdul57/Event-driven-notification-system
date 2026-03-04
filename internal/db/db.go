package db

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

var DB *pgxpool.Pool

func ConnectDB() error {

	err := godotenv.Load()
	if err != nil {
		return fmt.Errorf("error loading .env file.")
	}

	dsn := os.Getenv("db_url")
	if dsn == "" {
		log.Fatal("env variable not set")
	}

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("Failed to parse db config: %v\n", err)
	}

	config.MaxConns = 10
	config.MaxConnLifetime = time.Hour

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return fmt.Errorf("Failed to create db pool: %v\n", err)
	}

	if err := pool.Ping(context.Background()); err != nil {
		log.Fatalf("DB ping failed: %v\n", err)
	}

	DB = pool

	log.Println("Successfully connected to db")

	createTables()
	return nil
}

func createTables() {
	createUsersTable := `CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY,
    email VARCHAR(80) UNIQUE NOT NULL,
    password TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
`
	_, err := DB.Exec(context.Background(), createUsersTable)
	if err != nil {
		panic(fmt.Sprintf("Failed to create users table: %v\n", err))
	}
	log.Println("Successfully created users table")

	createEventsTable := `CREATE TABLE IF NOT EXISTS events (
    id UUID PRIMARY KEY,
	type TEXT NOT NULL,
	payload JSONB NOT NULL,
	status TEXT NOT NULL DEFAULT 'pending',
	retry_count INT NOT NULL DEFAULT 0,
	max_retries INT NOT NULL DEFAULT 5,
	processing_started_at TIMESTAMP,
	next_retry_at TIMESTAMP DEFAULT now(),
	created_at TIMESTAMP DEFAULT now(),
	updated_at TIMESTAMP DEFAULT now()

);
`
	_, err = DB.Exec(context.Background(), createEventsTable)
	if err != nil {
		panic(fmt.Sprintf("Failed to create events table: %v\n", err))
	}
	log.Println("Successfully created events table")

}
