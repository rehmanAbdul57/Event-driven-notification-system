package main

import (
	worker2 "Event-driven-notification-system/internal/worker"
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func main() {
	ctx := context.Background()

	db := initDB(ctx)
	defer db.Close()

	log.Println("worker started...")
	worker := worker2.NewWorker(db)
	go worker.Start(ctx)
	waitForShutdown()

	log.Println("worker shutting down...")
}

func initDB(ctx context.Context) *pgxpool.Pool {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("error loading .env file: %v\n", err)
	}
	dsn := os.Getenv("db_url")
	if dsn == "" {
		log.Fatal("env variable not set")
	}

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		log.Fatal("failed to parse db config.")
	}

	config.MaxConns = 10

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		log.Fatal("failed to connect to db pool")
	}
	if err = pool.Ping(ctx); err != nil {
		log.Fatal("failed to ping db pool")
	}
	log.Println("connected to db pool")
	return pool
}

func waitForShutdown() {
	sigChan := make(chan os.Signal, 1)

	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan
}
