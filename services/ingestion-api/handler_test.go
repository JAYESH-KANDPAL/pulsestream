package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
)

type mockProducer struct {
	allowEnqueue bool
	enqueued     int
}

func (m *mockProducer) Enqueue(_ string, _ []byte) bool {
	if !m.allowEnqueue {
		return false
	}
	m.enqueued++
	return true
}

func (m *mockProducer) Stats() (uint64, uint64) {
	return uint64(m.enqueued), 0
}

type mockLimiter struct {
	allow bool
}

func (m *mockLimiter) Allow(_ context.Context, _ string) (bool, int64) {
	return m.allow, 0
}

func setupTestApp(prod LogProducer, lim ServiceLimiter) *fiber.App {
	app := fiber.New()
	h := NewIngestHandler(prod, lim)
	app.Get("/health", h.Health)
	app.Post("/ingest", h.Ingest)
	return app
}

func TestIngestValidPayload(t *testing.T) {
	prod := &mockProducer{allowEnqueue: true}
	app := setupTestApp(prod, &mockLimiter{allow: true})

	body := `{"event_id":"evt-1","timestamp":"2026-12-16T07:00:00Z","service_name":"auth-service","level":"info","latency_ms":12.5,"payload":{"ok":true}}`
	req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test failed: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", resp.StatusCode)
	}
	if prod.enqueued != 1 {
		t.Fatalf("expected 1 enqueued message, got %d", prod.enqueued)
	}
}

func TestIngestValidationErrors(t *testing.T) {
	app := setupTestApp(&mockProducer{allowEnqueue: true}, &mockLimiter{allow: true})

	cases := []struct {
		name string
		body string
	}{
		{"invalid json", `{bad`},
		{"missing event_id", `{"timestamp":"2026-12-16T07:00:00Z","service_name":"auth","level":"INFO","latency_ms":1,"payload":{}}`},
		{"invalid timestamp", `{"event_id":"1","timestamp":"not-a-date","service_name":"auth","level":"INFO","latency_ms":1,"payload":{}}`},
		{"invalid level", `{"event_id":"1","timestamp":"2026-12-16T07:00:00Z","service_name":"auth","level":"TRACE","latency_ms":1,"payload":{}}`},
		{"negative latency", `{"event_id":"1","timestamp":"2026-12-16T07:00:00Z","service_name":"auth","level":"INFO","latency_ms":-5,"payload":{}}`},
		{"null payload", `{"event_id":"1","timestamp":"2026-12-16T07:00:00Z","service_name":"auth","level":"INFO","latency_ms":1,"payload":null}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			resp, err := app.Test(req)
			if err != nil {
				t.Fatalf("app.Test failed: %v", err)
			}
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("expected 400 Bad Request, got %d", resp.StatusCode)
			}
		})
	}
}

func TestIngestRateLimited(t *testing.T) {
	app := setupTestApp(&mockProducer{allowEnqueue: true}, &mockLimiter{allow: false})

	body := `{"event_id":"evt-2","timestamp":"2026-12-16T07:00:00Z","service_name":"auth-service","level":"INFO","latency_ms":5,"payload":{"ok":true}}`
	req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test failed: %v", err)
	}
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests, got %d", resp.StatusCode)
	}
}

func TestIngestBackpressure(t *testing.T) {
	app := setupTestApp(&mockProducer{allowEnqueue: false}, &mockLimiter{allow: true})

	body := `{"event_id":"evt-3","timestamp":"2026-12-16T07:00:00Z","service_name":"auth-service","level":"INFO","latency_ms":5,"payload":{"ok":true}}`
	req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test failed: %v", err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d", resp.StatusCode)
	}
}
