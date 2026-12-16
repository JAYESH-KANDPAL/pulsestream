package main

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"
)

// LogProducer defines the asynchronous Kafka producer interface used by IngestHandler.
type LogProducer interface {
	Enqueue(serviceName string, payload []byte) bool
	Stats() (published uint64, failed uint64)
}

// ServiceLimiter defines the per-service rate limiter interface used by IngestHandler.
type ServiceLimiter interface {
	Allow(ctx context.Context, serviceName string) (bool, int64)
}

var validLevels = map[string]struct{}{
	"DEBUG": {},
	"INFO":  {},
	"WARN":  {},
	"ERROR": {},
	"FATAL": {},
}

// LogEvent represents the incoming structured log schema for POST /ingest.
type LogEvent struct {
	EventID     string          `json:"event_id"`
	Timestamp   string          `json:"timestamp"`
	ServiceName string          `json:"service_name"`
	Level       string          `json:"level"`
	LatencyMs   *float64        `json:"latency_ms"`
	Payload     json.RawMessage `json:"payload"`
}

// IngestHandler handles HTTP log ingestion and health checks.
type IngestHandler struct {
	producer LogProducer
	limiter  ServiceLimiter
}

// NewIngestHandler creates a new IngestHandler backed by LogProducer and ServiceLimiter.
func NewIngestHandler(producer LogProducer, limiter ServiceLimiter) *IngestHandler {
	return &IngestHandler{
		producer: producer,
		limiter:  limiter,
	}
}

// Health returns service readiness and producer counters.
func (h *IngestHandler) Health(c *fiber.Ctx) error {
	published, failed := h.producer.Stats()
	return c.Status(fiber.StatusOK).JSON(fiber.Map{
		"status":    "ok",
		"published": published,
		"failed":    failed,
	})
}

// Ingest validates an incoming JSON log event and enqueues it asynchronously to Kafka.
func (h *IngestHandler) Ingest(c *fiber.Ctx) error {
	var event LogEvent
	if err := c.BodyParser(&event); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid JSON body",
		})
	}

	if errMsg := validateLogEvent(&event); errMsg != "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": errMsg,
		})
	}

	if allowed, _ := h.limiter.Allow(c.UserContext(), event.ServiceName); !allowed {
		c.Set("Retry-After", "1")
		return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{
			"error":        "rate limit exceeded",
			"service_name": event.ServiceName,
		})
	}

	// Normalize level to uppercase before serializing to Kafka.
	event.Level = strings.ToUpper(strings.TrimSpace(event.Level))

	encoded, err := json.Marshal(event)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "failed to serialize log event",
		})
	}

	if !h.producer.Enqueue(event.ServiceName, encoded) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "ingestion queue saturated, retry later",
		})
	}

	return c.Status(fiber.StatusAccepted).JSON(fiber.Map{
		"status":   "accepted",
		"event_id": event.EventID,
	})
}

func validateLogEvent(e *LogEvent) string {
	if strings.TrimSpace(e.EventID) == "" {
		return "event_id is required"
	}
	if strings.TrimSpace(e.Timestamp) == "" {
		return "timestamp is required"
	}
	if _, err := time.Parse(time.RFC3339Nano, e.Timestamp); err != nil {
		return "timestamp must be a valid RFC3339/ISO-8601 string"
	}
	if strings.TrimSpace(e.ServiceName) == "" {
		return "service_name is required"
	}
	level := strings.ToUpper(strings.TrimSpace(e.Level))
	if _, ok := validLevels[level]; !ok {
		return "level must be one of DEBUG, INFO, WARN, ERROR, FATAL"
	}
	if e.LatencyMs == nil || *e.LatencyMs < 0 {
		return "latency_ms is required and must be >= 0"
	}
	if len(e.Payload) == 0 || string(e.Payload) == "null" {
		return "payload is required and must be non-null JSON"
	}
	return ""
}
