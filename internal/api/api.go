package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/task"
	"sis-textanalyzer/internal/worker"
)

const MaxBodyBytes = 64 << 10

type TaskService interface {
	CreateAndSubmit(ctx context.Context, input string) (task.Task, error)
	Get(id task.ID) (task.Task, error)
}

type Handler struct {
	svc           TaskService
	submitTimeout time.Duration
	mux           *http.ServeMux
}

func NewHandler(svc TaskService, submitTimeout time.Duration) *Handler {
	h := &Handler{svc: svc, submitTimeout: submitTimeout, mux: http.NewServeMux()}
	h.mux.HandleFunc("POST /tasks", h.createTask)
	h.mux.HandleFunc("GET /tasks/{id}", h.getTask)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

type CreateRequest struct {
	Text string `json:"text"`
}

type TaskResponse struct {
	ID     string          `json:"id"`
	Status string          `json:"status"`
	Result *ResultResponse `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

type ResultResponse struct {
	Characters    int            `json:"characters"`
	Words         int            `json:"words"`
	UniqueWords   int            `json:"unique_words"`
	Sentences     int            `json:"sentences"`
	AvgWordLength float64        `json:"avg_word_length"`
	TopWords      []WordResponse `json:"top_words"`
}

type WordResponse struct {
	Word  string `json:"word"`
	Count int    `json:"count"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

func (h *Handler) createTask(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var req CreateRequest
	if err := dec.Decode(&req); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body is too large")
			return
		}
		writeError(w, http.StatusBadRequest, "malformed JSON: "+err.Error())
		return
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeError(w, http.StatusBadRequest, "malformed JSON: body must contain a single JSON object")
		return
	}

	ctx := r.Context()
	if h.submitTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, h.submitTimeout)
		defer cancel()
	}

	t, err := h.svc.CreateAndSubmit(ctx, req.Text)
	if err != nil {
		status := statusFor(err)
		if status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
		writeError(w, status, messageFor(status, err))
		return
	}

	w.Header().Set("Location", "/tasks/"+string(t.ID))
	writeJSON(w, http.StatusAccepted, toResponse(t))
}

func (h *Handler) getTask(w http.ResponseWriter, r *http.Request) {
	t, err := h.svc.Get(task.ID(r.PathValue("id")))
	if err != nil {
		status := statusFor(err)
		writeError(w, status, messageFor(status, err))
		return
	}
	writeJSON(w, http.StatusOK, toResponse(t))
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, task.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, analyzer.ErrEmptyInput),
		errors.Is(err, analyzer.ErrNoWords),
		errors.Is(err, analyzer.ErrInputTooLong),
		errors.Is(err, analyzer.ErrInvalidUTF8):
		return http.StatusUnprocessableEntity
	case errors.Is(err, worker.ErrQueueFull),
		errors.Is(err, worker.ErrPoolStopped),
		errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func messageFor(status int, err error) string {
	switch {
	case status == http.StatusInternalServerError:
		return "internal server error"
	case errors.Is(err, worker.ErrPoolStopped):
		return "server is shutting down, task was not accepted"
	case errors.Is(err, worker.ErrQueueFull):
		return "task queue is full, try again later"
	case status == http.StatusServiceUnavailable:
		return "request was canceled before the task was accepted"
	default:
		return err.Error()
	}
}

func toResponse(t task.Task) TaskResponse {
	resp := TaskResponse{ID: string(t.ID), Status: t.State.String(), Error: t.Err}
	if t.Result != nil {
		r := t.Result
		words := make([]WordResponse, 0, len(r.TopWords))
		for _, wf := range r.TopWords {
			words = append(words, WordResponse{Word: wf.Word, Count: wf.Count})
		}
		resp.Result = &ResultResponse{
			Characters:    r.Characters,
			Words:         r.Words,
			UniqueWords:   r.UniqueWords,
			Sentences:     r.Sentences,
			AvgWordLength: r.AvgWordLength,
			TopWords:      words,
		}
	}
	return resp
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, ErrorResponse{Error: msg})
}
