package scheduler

import (
	"time"

	enumspb "go.temporal.io/api/enums/v1"
)

const TaskQueue = "fintech-scheduler"

// HTTPTarget describes the external API endpoint in the main fintech service
// that Temporal will invoke on each scheduled run.
type HTTPTarget struct {
	URL            string            `json:"url"`
	Method         string            `json:"method,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	Body           any               `json:"body,omitempty"`
	TimeoutSeconds int               `json:"timeout_seconds,omitempty"`
}

// WorkflowInput is passed by the Temporal Schedule into each workflow execution.
type WorkflowInput struct {
	ScheduleID string     `json:"schedule_id"`
	Target     HTTPTarget `json:"target"`
}

// JobResult captures the outcome of a single scheduled HTTP execution.
type JobResult struct {
	StatusCode     int       `json:"status_code"`
	ResponseBody   string    `json:"response_body"`
	IdempotencyKey string    `json:"idempotency_key"`
	ScheduledAt    time.Time `json:"scheduled_at"`
}

// CreateScheduleRequest is the payload sent by the main fintech app to create a schedule.
type CreateScheduleRequest struct {
	ScheduleID         string     `json:"schedule_id"`
	WorkflowID         string     `json:"workflow_id,omitempty"`
	EverySeconds       int        `json:"every_seconds,omitempty"`
	CronExpression     string     `json:"cron_expression,omitempty"`
	TimeZone           string     `json:"time_zone,omitempty"`
	OverlapPolicy      string     `json:"overlap_policy,omitempty"`
	PauseOnFailure     bool       `json:"pause_on_failure,omitempty"`
	TriggerImmediately bool       `json:"trigger_immediately,omitempty"`
	Target             HTTPTarget `json:"target"`
}

// NoteRequest is used when pausing or unpausing a schedule.
type NoteRequest struct {
	Note string `json:"note"`
}

// TriggerRequest optionally overrides the overlap policy for an immediate run.
type TriggerRequest struct {
	OverlapPolicy string `json:"overlap_policy,omitempty"`
}

// BackfillRequest runs the schedule for a past [Start, End] window.
type BackfillRequest struct {
	Start         time.Time `json:"start"`
	End           time.Time `json:"end"`
	OverlapPolicy string    `json:"overlap_policy,omitempty"`
}

func parseOverlapPolicy(raw string) enumspb.ScheduleOverlapPolicy {
	switch raw {
	case "", "skip", "SKIP":
		return enumspb.SCHEDULE_OVERLAP_POLICY_SKIP
	case "buffer_one", "BUFFER_ONE":
		return enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
	case "buffer_all", "BUFFER_ALL":
		return enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL
	case "cancel_other", "CANCEL_OTHER":
		return enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER
	case "terminate_other", "TERMINATE_OTHER":
		return enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER
	case "allow_all", "ALLOW_ALL":
		return enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	default:
		return enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED
	}
}
