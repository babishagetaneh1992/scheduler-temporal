package scheduler

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

// NewMux returns the HTTP control API used by the main fintech service to manage Temporal schedules.
func NewMux(c client.Client) *http.ServeMux {
	mux := http.NewServeMux()
	h := &handler{client: c}

	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("POST /schedules", h.createSchedule)
	mux.HandleFunc("GET /schedules/{id}", h.describeSchedule)
	mux.HandleFunc("POST /schedules/{id}/pause", h.pauseSchedule)
	mux.HandleFunc("POST /schedules/{id}/unpause", h.unpauseSchedule)
	mux.HandleFunc("POST /schedules/{id}/trigger", h.triggerSchedule)
	mux.HandleFunc("POST /schedules/{id}/backfill", h.backfillSchedule)
	mux.HandleFunc("DELETE /schedules/{id}", h.deleteSchedule)

	return mux
}

type handler struct {
	client client.Client
}

func (h *handler) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) createSchedule(w http.ResponseWriter, r *http.Request) {
	var req CreateScheduleRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid json: %v", err))
		return
	}
	if strings.TrimSpace(req.ScheduleID) == "" {
		writeError(w, http.StatusBadRequest, "schedule_id is required")
		return
	}
	if strings.TrimSpace(req.Target.URL) == "" {
		writeError(w, http.StatusBadRequest, "target.url is required")
		return
	}
	if req.EverySeconds <= 0 && strings.TrimSpace(req.CronExpression) == "" {
		writeError(w, http.StatusBadRequest, "either every_seconds (> 0) or cron_expression is required")
		return
	}

	overlap := parseOverlapPolicy(req.OverlapPolicy)
	if overlap == enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED {
		writeError(w, http.StatusBadRequest, "invalid overlap_policy")
		return
	}

	workflowID := strings.TrimSpace(req.WorkflowID)
	if workflowID == "" {
		workflowID = req.ScheduleID + "-wf"
	}

	spec := client.ScheduleSpec{
		TimeZoneName: req.TimeZone,
	}
	if req.EverySeconds > 0 {
		spec.Intervals = []client.ScheduleIntervalSpec{
			{Every: time.Duration(req.EverySeconds) * time.Second},
		}
	}
	if strings.TrimSpace(req.CronExpression) != "" {
		spec.CronExpressions = []string{strings.TrimSpace(req.CronExpression)}
	}

	opts := client.ScheduleOptions{
		ID:                 req.ScheduleID,
		Spec:               spec,
		Overlap:            overlap,
		PauseOnFailure:     req.PauseOnFailure,
		TriggerImmediately: req.TriggerImmediately,
		Action: &client.ScheduleWorkflowAction{
			ID:        workflowID,
			Workflow:  ScheduledHTTPWorkflow,
			TaskQueue: TaskQueue,
			Args: []any{WorkflowInput{
				ScheduleID: req.ScheduleID,
				Target:     req.Target,
			}},
		},
	}

	handle, err := h.client.ScheduleClient().Create(r.Context(), opts)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("create schedule: %v", err))
		return
	}

	writeJSON(w, http.StatusCreated, map[string]string{
		"schedule_id":        handle.GetID(),
		"workflow_id_prefix": workflowID,
		"task_queue":         TaskQueue,
	})
}

func (h *handler) describeSchedule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	desc, err := h.client.ScheduleClient().GetHandle(r.Context(), id).Describe(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("describe schedule: %v", err))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"schedule_id":   id,
		"paused":        desc.Schedule.State.Paused,
		"note":          desc.Schedule.State.Note,
		"num_actions":   desc.Info.NumActions,
		"next_actions":  desc.Info.NextActionTimes,
		"overlap":       desc.Schedule.Policy.Overlap.String(),
		"catchup":       desc.Schedule.Policy.CatchupWindow.String(),
		"pause_on_fail": desc.Schedule.Policy.PauseOnFailure,
	})
}

func (h *handler) pauseSchedule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req NoteRequest
	_ = json.NewDecoder(r.Body).Decode(&req)

	err := h.client.ScheduleClient().GetHandle(r.Context(), id).Pause(r.Context(), client.SchedulePauseOptions{
		Note: req.Note,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("pause schedule: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"schedule_id": id, "status": "paused"})
}

func (h *handler) unpauseSchedule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req NoteRequest
	_ = json.NewDecoder(r.Body).Decode(&req)

	err := h.client.ScheduleClient().GetHandle(r.Context(), id).Unpause(r.Context(), client.ScheduleUnpauseOptions{
		Note: req.Note,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("unpause schedule: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"schedule_id": id, "status": "active"})
}

func (h *handler) triggerSchedule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req TriggerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, http.ErrBodyReadAfterClose) && err.Error() != "EOF" {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid json: %v", err))
		return
	}

	var overlap enumspb.ScheduleOverlapPolicy
	if req.OverlapPolicy != "" {
		overlap = parseOverlapPolicy(req.OverlapPolicy)
		if overlap == enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED {
			writeError(w, http.StatusBadRequest, "invalid overlap_policy")
			return
		}
	}

	err := h.client.ScheduleClient().GetHandle(r.Context(), id).Trigger(r.Context(), client.ScheduleTriggerOptions{
		Overlap: overlap,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("trigger schedule: %v", err))
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"schedule_id": id, "status": "triggered"})
}

func (h *handler) backfillSchedule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req BackfillRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid json: %v", err))
		return
	}
	if req.Start.IsZero() || req.End.IsZero() || !req.End.After(req.Start) {
		writeError(w, http.StatusBadRequest, "valid start and end timestamps (end > start) are required")
		return
	}

	overlap := enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL
	if req.OverlapPolicy != "" {
		overlap = parseOverlapPolicy(req.OverlapPolicy)
		if overlap == enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED {
			writeError(w, http.StatusBadRequest, "invalid overlap_policy")
			return
		}
	}

	err := h.client.ScheduleClient().GetHandle(r.Context(), id).Backfill(r.Context(), client.ScheduleBackfillOptions{
		Backfill: []client.ScheduleBackfill{
			{
				Start:   req.Start,
				End:     req.End,
				Overlap: overlap,
			},
		},
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("backfill schedule: %v", err))
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"schedule_id": id,
		"status":      "backfill_submitted",
		"start":       req.Start,
		"end":         req.End,
	})
}

func (h *handler) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := h.client.ScheduleClient().GetHandle(r.Context(), id).Delete(r.Context()); err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("delete schedule: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"schedule_id": id, "status": "deleted"})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
