package scheduler

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestScheduledHTTPWorkflow_SuccessAndHeaders(t *testing.T) {
	var gotMethod, gotIdemp, gotSchedule, gotScheduledAt string
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotIdemp = r.Header.Get("Idempotency-Key")
		gotSchedule = r.Header.Get("X-Temporal-Schedule-ID")
		gotScheduledAt = r.Header.Get("X-Scheduled-At")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"charged":true}`))
	}))
	defer srv.Close()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivity(CallHTTPEndpointActivity)

	env.ExecuteWorkflow(ScheduledHTTPWorkflow, WorkflowInput{
		ScheduleID: "billing-acct-101",
		Target: HTTPTarget{
			URL:    srv.URL + "/internal/billing/run",
			Method: http.MethodPost,
			Body:   map[string]any{"account_id": "acct-101", "amount_cents": 2500},
		},
	})

	if !env.IsWorkflowCompleted() {
		t.Fatal("expected workflow to complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected workflow error: %v", err)
	}

	var result JobResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("failed to decode workflow result: %v", err)
	}
	if result.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", result.StatusCode)
	}
	if gotMethod != http.MethodPost {
		t.Fatalf("expected POST, got %s", gotMethod)
	}
	if gotIdemp == "" || gotSchedule != "billing-acct-101" || gotScheduledAt == "" {
		t.Fatalf("missing expected headers: idemp=%q schedule=%q scheduledAt=%q", gotIdemp, gotSchedule, gotScheduledAt)
	}
	if gotBody["account_id"] != "acct-101" {
		t.Fatalf("unexpected body: %#v", gotBody)
	}
}

func TestScheduledHTTPWorkflow_Retries5xxAndStopsOn4xx(t *testing.T) {
	t.Run("retries 500 and succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) < 3 {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("temporary error"))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer srv.Close()

		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		env.RegisterActivity(CallHTTPEndpointActivity)

		env.ExecuteWorkflow(ScheduledHTTPWorkflow, WorkflowInput{
			ScheduleID: "retry-test",
			Target:     HTTPTarget{URL: srv.URL},
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("expected workflow to succeed after retries, got: %v", err)
		}
		if attempts.Load() != 3 {
			t.Fatalf("expected 3 attempts, got %d", attempts.Load())
		}
	})

	t.Run("does not retry 400", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("invalid account"))
		}))
		defer srv.Close()

		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		env.RegisterActivity(CallHTTPEndpointActivity)

		env.ExecuteWorkflow(ScheduledHTTPWorkflow, WorkflowInput{
			ScheduleID: "non-retryable-test",
			Target:     HTTPTarget{URL: srv.URL},
		})

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("expected workflow error on 400")
		}
		var appErr *temporal.ApplicationError
		if !errors.As(err, &appErr) || !appErr.NonRetryable() {
			t.Fatalf("expected non-retryable ApplicationError, got: %v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected exactly 1 attempt for 400, got %d", attempts.Load())
		}
	})
}
