package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

type RegistrationService interface {
	Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, error)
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

func (h *RegistrationHandler) Register(w http.ResponseWriter, r *http.Request) {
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
		StudentID:  req.StudentID,
		WorkshopID: req.WorkshopID,
	})
	if err != nil {
		h.handleError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusCreated, reg)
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
	case errors.Is(err, domain.ErrWorkshopFull):
		WriteError(w, http.StatusConflict, "WORKSHOP_FULL", "workshop has no available seats")
	case errors.Is(err, domain.ErrWorkshopClosed):
		WriteError(w, http.StatusConflict, "WORKSHOP_CLOSED", "workshop registration is closed")
	case errors.Is(err, domain.ErrAlreadyRegistered):
		WriteError(w, http.StatusConflict, "ALREADY_REGISTERED", "student is already registered for this workshop")
	default:
		h.logger.Error("registration handler failed",
			"method", r.Method,
			"path", r.URL.Path,
			"error", err,
		)
		WriteError(w, http.StatusServiceUnavailable, "DATABASE_UNAVAILABLE", "service temporarily unavailable")
	}
}
