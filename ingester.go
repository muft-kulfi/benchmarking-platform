package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

// Configuration
const (
	BrokerAddress = "localhost:9092"
	TopicName     = "bot_telemetry"
	GroupID       = "telemetry_ingester_group"
	DBConnString  = "postgres://user:password@localhost:5432/telemetrydb?sslmode=disable"
	BatchSize     = 5000 // How many records to hold in memory before writing to DB
)

// Structs
// This matches the JSON payload bots will push to Redpanda
type MetricPayload struct {
	SubmissionID string  `json:"submission_id"`
	BotID        int     `json:"bot_id"`
	LatencyUS    float64 `json:"latency_us"`
	IsSuccessful bool    `json:"is_successful"`
	Timestamp    int64   `json:"timestamp"` // Unix timestamp in milliseconds
}

func main() {
	ctx := context.Background()
	dbPool, err := pgxpool.New(ctx, DBConnString)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v\n", err)
	}
	defer dbPool.Close()
	log.Println("Connected to TimescaleDB.")

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{BrokerAddress},
		GroupID:        GroupID,
		Topic:          TopicName,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second, // Commit offsets every second
	})
	defer reader.Close()
	log.Println("Listening for telemetry on Redpanda...")

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	batch := make([][]interface{}, 0, BatchSize)
	
	flushTicker := time.NewTicker(1 * time.Second)
	defer flushTicker.Stop()

	for {
		select {
		case <-sigchan:
			log.Println("Shutting down ingester...")
			if len(batch) > 0 {
				flushToDB(ctx, dbPool, batch)
			}
			return

		case <-flushTicker.C:
			if len(batch) > 0 {
				flushToDB(ctx, dbPool, batch)
				batch = make([][]interface{}, 0, BatchSize)
			}

		default:
			msg, err := reader.ReadMessage(ctx)
			if err != nil {
				log.Printf("Error reading message: %v", err)
				continue
			}

			var payload MetricPayload
			if err := json.Unmarshal(msg.Value, &payload); err != nil {
				log.Printf("Failed to unmarshal JSON: %v", err)
				continue
			}

			eventTime := time.UnixMilli(payload.Timestamp)

			row := []interface{}{
				eventTime,
				payload.SubmissionID,
				payload.BotID,
				payload.LatencyUS,
				payload.IsSuccessful,
			}
			batch = append(batch, row)

			if len(batch) >= BatchSize {
				flushToDB(ctx, dbPool, batch)
				batch = make([][]interface{}, 0, BatchSize)
			}
		}
	}
}

func flushToDB(ctx context.Context, pool *pgxpool.Pool, rows [][]interface{}) {
	copyCount, err := pool.CopyFrom(
		ctx,
		pgx.Identifier{"bot_metrics"},
		[]string{"time", "submission_id", "bot_id", "latency_us", "is_successful"},
		pgx.CopyFromRows(rows),
	)
	
	if err != nil {
		log.Printf("Failed to batch insert into DB: %v", err)
	} else {
		log.Printf("Successfully ingested %d metrics.", copyCount)
	}
}