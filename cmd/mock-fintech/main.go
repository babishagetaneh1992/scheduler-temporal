package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type billingRecord struct {
	IdempotencyKey string    `json:"idempotency_key"`
	ScheduleID     string    `json:"schedule_id"`
	WorkflowID     string    `json:"workflow_id"`
	ScheduledAt    string    `json:"scheduled_at"`
	ReceivedAt     time.Time `json:"received_at"`
	Payload        any       `json:"payload"`
}

func main() {
	addr := ":8080"
	if v := os.Getenv("MOCK_FINTECH_ADDR"); v != "" {
		addr = v
	}

	var (
		mu      sync.Mutex
		seen    = make(map[string]billingRecord)
		records []billingRecord
	)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/billing/run", func(w http.ResponseWriter, r *http.Request) {
		if delayStr := r.URL.Query().Get("delay"); delayStr != "" {
			if d, err := time.ParseDuration(delayStr); err == nil && d > 0 {
				log.Printf("simulating slow processing for %s...", d)
				select {
				case <-time.After(d):
				case <-r.Context().Done():
					log.Printf("request canceled while waiting")
					return
				}
			}
		}

		if statusStr := r.URL.Query().Get("status"); statusStr != "" {
			if code, err := strconv.Atoi(statusStr); err == nil && code >= 400 {
				log.Printf("simulating HTTP %d error", code)
				http.Error(w, "simulated fintech downstream failure", code)
				return
			}
		}

		bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}
		var payload any
		if len(bodyBytes) > 0 {
			_ = json.Unmarshal(bodyBytes, &payload)
		}

		idempKey := r.Header.Get("Idempotency-Key")
		scheduleID := r.Header.Get("X-Temporal-Schedule-ID")
		workflowID := r.Header.Get("X-Temporal-Workflow-ID")
		scheduledAt := r.Header.Get("X-Scheduled-At")

		mu.Lock()
		defer mu.Unlock()

		if idempKey != "" {
			if existing, ok := seen[idempKey]; ok {
				log.Printf("duplicate Idempotency-Key=%s (skipping double-charge)", idempKey)
				writeJSON(w, http.StatusOK, map[string]any{
					"status":   "already_processed",
					"record":   existing,
					"deduped":  true,
					"schedule": scheduleID,
				})
				return
			}
		}

		rec := billingRecord{
			IdempotencyKey: idempKey,
			ScheduleID:     scheduleID,
			WorkflowID:     workflowID,
			ScheduledAt:    scheduledAt,
			ReceivedAt:     time.Now().UTC(),
			Payload:        payload,
		}
		if idempKey != "" {
			seen[idempKey] = rec
		}
		records = append(records, rec)

		log.Printf("processed billing run: schedule=%s workflow=%s scheduled_at=%s", scheduleID, workflowID, scheduledAt)
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "charged",
			"record": rec,
		})
	})

	mux.HandleFunc("GET /internal/billing/records", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		writeJSON(w, http.StatusOK, records)
	})

	log.Printf("Mock fintech API listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("mock fintech server failed: %v", err)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
