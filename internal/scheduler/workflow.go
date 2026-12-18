package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

var scheduledStartTimeKey = temporal.NewSearchAttributeKeyTime("TemporalScheduledStartTime")

// HTTPActivityInput contains the resolved workflow metadata and target endpoint.
type HTTPActivityInput struct {
	ScheduleID  string
	WorkflowID  string
	ScheduledAt time.Time
	Target      HTTPTarget
}

// ScheduledHTTPWorkflow runs on every schedule tick (or backfill) and calls the target endpoint.
func ScheduledHTTPWorkflow(ctx workflow.Context, input WorkflowInput) (JobResult, error) {
	info := workflow.GetInfo(ctx)
	scheduledAt := info.WorkflowStartTime
	if ts, ok := workflow.GetTypedSearchAttributes(ctx).GetTime(scheduledStartTimeKey); ok && !ts.IsZero() {
		scheduledAt = ts
	}

	timeout := 30 * time.Second
	if input.Target.TimeoutSeconds > 0 {
		timeout = time.Duration(input.Target.TimeoutSeconds) * time.Second
	}

	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: timeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    5,
		},
	})

	req := HTTPActivityInput{
		ScheduleID:  input.ScheduleID,
		WorkflowID:  info.WorkflowExecution.ID,
		ScheduledAt: scheduledAt.UTC(),
		Target:      input.Target,
	}

	var result JobResult
	err := workflow.ExecuteActivity(actCtx, CallHTTPEndpointActivity, req).Get(ctx, &result)
	return result, err
}

// CallHTTPEndpointActivity sends the HTTP request with fintech idempotency and schedule headers.
func CallHTTPEndpointActivity(ctx context.Context, req HTTPActivityInput) (JobResult, error) {
	method := strings.ToUpper(strings.TrimSpace(req.Target.Method))
	if method == "" {
		method = http.MethodPost
	}

	var bodyReader io.Reader
	if req.Target.Body != nil {
		raw, err := json.Marshal(req.Target.Body)
		if err != nil {
			return JobResult{}, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("marshal target body: %v", err),
				"InvalidPayload",
				err,
			)
		}
		bodyReader = bytes.NewReader(raw)
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, req.Target.URL, bodyReader)
	if err != nil {
		return JobResult{}, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("build http request: %v", err),
			"InvalidRequest",
			err,
		)
	}

	for k, v := range req.Target.Headers {
		httpReq.Header.Set(k, v)
	}
	if req.Target.Body != nil && httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", "application/json")
	}

	// Deterministic headers so the main fintech service can enforce idempotency and time-window logic.
	httpReq.Header.Set("Idempotency-Key", req.WorkflowID)
	httpReq.Header.Set("X-Temporal-Workflow-ID", req.WorkflowID)
	if req.ScheduleID != "" {
		httpReq.Header.Set("X-Temporal-Schedule-ID", req.ScheduleID)
	}
	if !req.ScheduledAt.IsZero() {
		httpReq.Header.Set("X-Scheduled-At", req.ScheduledAt.Format(time.RFC3339))
	}

	timeout := 30 * time.Second
	if req.Target.TimeoutSeconds > 0 {
		timeout = time.Duration(req.Target.TimeoutSeconds) * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}

	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return JobResult{}, fmt.Errorf("call %s %s: %w", method, req.Target.URL, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return JobResult{}, fmt.Errorf("read response body: %w", err)
	}

	result := JobResult{
		StatusCode:     resp.StatusCode,
		ResponseBody:   string(respBytes),
		IdempotencyKey: req.WorkflowID,
		ScheduledAt:    req.ScheduledAt,
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return result, nil
	}

	// 4xx client errors (except 408 timeout and 429 rate-limit) should not be retried blindly.
	if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
		resp.StatusCode != http.StatusRequestTimeout &&
		resp.StatusCode != http.StatusTooManyRequests {
		return result, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("target returned non-retryable status %d: %s", resp.StatusCode, result.ResponseBody),
			"TargetClientError",
			nil,
		)
	}

	return result, fmt.Errorf("target returned retryable status %d: %s", resp.StatusCode, result.ResponseBody)
}
