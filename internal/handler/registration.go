package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

type RegistrationService interface {
	Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, error)
	Cancel(ctx context.Context, registrationID int64) (domain.Registration, error)
	ListByStudentID(ctx context.Context, studentID int64) ([]domain.Registration, error)
}

type RegistrationHandler struct {
	svc    RegistrationService
	logger *slog.Logger
}

func NewRegistrationHandler(svc RegistrationService, logger *slog.Logger) *RegistrationHandler {
	return &RegistrationHandler{
		svc:    svc,
		logger: logger,
	}
}

type registerRequest struct {
	StudentID  int64 `json:"student_id"`
	WorkshopID int64 `json:"workshop_id"`
}

// Register handles POST /v1/registrations.
func (h *RegistrationHandler) Register(w http.ResponseWriter, r *http.Request) {
	// Reject an explicitly sent but blank Idempotency-Key header (e.g., "Idempotency-Key:   ").
	var idemKey string
	if vals := r.Header.Values("Idempotency-Key"); len(vals) > 0 {
		idemKey = strings.TrimSpace(vals[0])
		if idemKey == "" {
			WriteError(w, http.StatusBadRequest, "INVALID_REQUEST", "Idempotency-Key header cannot be blank")
			return
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var req registerRequest
	if err := dec.Decode(&req); err != nil {
		WriteError(w, http.StatusBadRequest, "INVALID_REQUEST", "invalid JSON request body")
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		WriteError(w, http.StatusBadRequest, "INVALID_REQUEST", "request body must contain a single JSON object")
		return
	}

	reg, err := h.svc.Register(r.Context(), domain.RegisterInput{
		StudentID:      req.StudentID,
		WorkshopID:     req.WorkshopID,
		IdempotencyKey: idemKey,
	})
	if err != nil {
		h.handleError(w, r, err)
		return
	}

	WriteJSON(w, http.StatusCreated, reg)
}

// Cancel handles DELETE /v1/registrations/{id}.
func (h *RegistrationHandler) Cancel(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		WriteError(w, http.StatusBadRequest, "INVALID_REQUEST", "registration id must be a positive integer")
		return
	}

	reg, err := h.svc.Cancel(r.Context(), id)
	if err != nil {
		h.handleError(w, r, err)
		return
	}

	WriteJSON(w, http.StatusOK, reg)
}

// ListByStudent handles GET /v1/students/{id}/registrations.
func (h *RegistrationHandler) ListByStudent(w http.ResponseWriter, r *http.Request) {
	studentID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || studentID <= 0 {
		WriteError(w, http.StatusBadRequest, "INVALID_REQUEST", "student id must be a positive integer")
		return
	}

	regs, err := h.svc.ListByStudentID(r.Context(), studentID)
	if err != nil {
		h.handleError(w, r, err)
		return
	}

	WriteJSON(w, http.StatusOK, map[string]any{
		"registrations": regs,
	})
}

func (h *RegistrationHandler) handleError(w http.ResponseWriter, r *http.Request, err error) {
	var valErr domain.ValidationError
	if errors.As(err, &valErr) {
		WriteError(w, http.StatusBadRequest, "INVALID_REQUEST", valErr.Message)
		return
	}

	switch {
	case errors.Is(err, domain.ErrStudentNotFound):
		WriteError(w, http.StatusBadRequest, "INVALID_REQUEST", "student not found")
	case errors.Is(err, domain.ErrWorkshopNotFound):
		WriteError(w, http.StatusNotFound, "WORKSHOP_NOT_FOUND", "workshop not found")
	case errors.Is(err, domain.ErrRegistrationNotFound):
		WriteError(w, http.StatusNotFound, "REGISTRATION_NOT_FOUND", "registration not found")
	case errors.Is(err, domain.ErrWorkshopFull):
		WriteError(w, http.StatusConflict, "WORKSHOP_FULL", "workshop has no available seats")
	case errors.Is(err, domain.ErrWorkshopClosed):
		WriteError(w, http.StatusConflict, "WORKSHOP_CLOSED", "workshop registration is closed")
	case errors.Is(err, domain.ErrAlreadyRegistered):
		WriteError(w, http.StatusConflict, "ALREADY_REGISTERED", "student is already registered for this workshop")
	case errors.Is(err, domain.ErrIdempotencyConflict):
		WriteError(w, http.StatusConflict, "IDEMPOTENCY_CONFLICT", "idempotency key was already used with a different request")
	default:
		h.logger.Error("registration handler failed",
			"method", r.Method,
			"path", r.URL.Path,
			"error", err,
		)
		WriteError(w, http.StatusServiceUnavailable, "DATABASE_UNAVAILABLE", "service temporarily unavailable")
	}
}
