package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/recover"
)

func main() {
	port := getEnv("PORT", "8080")
	brokersEnv := getEnv("KAFKA_BROKERS", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "raw-logs")
	brokers := strings.Split(brokersEnv, ",")

	producer, err := connectWithRetry(brokers, topic, 10, 3*time.Second)
	if err != nil {
		log.Fatalf("failed to initialize Kafka producer: %v", err)
	}
	defer producer.Close()

	app := fiber.New(fiber.Config{
		AppName:      "PulseStream Ingestion API",
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  30 * time.Second,
	})
	app.Use(recover.New())

	handler := NewIngestHandler(producer)
	app.Get("/health", handler.Health)
	app.Post("/ingest", handler.Ingest)

	go func() {
		log.Printf("PulseStream Ingestion API listening on :%s (brokers=%v, topic=%s)", port, brokers, topic)
		if err := app.Listen(":" + port); err != nil {
			log.Printf("server stopped: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down ingestion API...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := app.ShutdownWithContext(ctx); err != nil {
		log.Printf("fiber shutdown error: %v", err)
	}
	log.Println("draining Kafka async producer...")
}

func connectWithRetry(brokers []string, topic string, maxAttempts int, delay time.Duration) (*KafkaProducer, error) {
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		producer, err := NewKafkaProducer(brokers, topic)
		if err == nil {
			return producer, nil
		}
		lastErr = err
		log.Printf("waiting for Kafka brokers (%d/%d): %v", attempt, maxAttempts, err)
		time.Sleep(delay)
	}
	return nil, lastErr
}

func getEnv(key, fallback string) string {
	if val := strings.TrimSpace(os.Getenv(key)); val != "" {
		return val
	}
	return fallback
}
