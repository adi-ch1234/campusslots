package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

type fakeRegistrationService struct {
	registerFn        func(ctx context.Context, input domain.RegisterInput) (domain.Registration, error)
	cancelFn          func(ctx context.Context, registrationID int64) (domain.Registration, error)
	listByStudentFn   func(ctx context.Context, studentID int64) ([]domain.Registration, error)
	registerCalls     int
	cancelCalls       int
	lastRegisterInput domain.RegisterInput
}

func (f *fakeRegistrationService) Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, error) {
	f.registerCalls++
	f.lastRegisterInput = input
	if f.registerFn != nil {
		return f.registerFn(ctx, input)
	}
	return domain.Registration{}, nil
}

func (f *fakeRegistrationService) Cancel(ctx context.Context, registrationID int64) (domain.Registration, error) {
	f.cancelCalls++
	if f.cancelFn != nil {
		return f.cancelFn(ctx, registrationID)
	}
	return domain.Registration{}, nil
}

func (f *fakeRegistrationService) ListByStudentID(ctx context.Context, studentID int64) ([]domain.Registration, error) {
	if f.listByStudentFn != nil {
		return f.listByStudentFn(ctx, studentID)
	}
	return nil, nil
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRegistrationHandler_Register_Success(t *testing.T) {
	svc := &fakeRegistrationService{
		registerFn: func(_ context.Context, input domain.RegisterInput) (domain.Registration, error) {
			return domain.Registration{
				ID:         42,
				StudentID:  input.StudentID,
				WorkshopID: input.WorkshopID,
				Status:     domain.RegistrationStatusActive,
				CreatedAt:  time.Date(2026, 11, 27, 8, 0, 0, 0, time.UTC),
			}, nil
		},
	}

	h := NewRegistrationHandler(svc, testLogger())

	req := httptest.NewRequest(http.MethodPost, "/v1/registrations", strings.NewReader(`{"student_id":8,"workshop_id":7}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "abc-123")
	rec := httptest.NewRecorder()

	h.Register(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected status 201, got %d (body: %s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}
	if svc.lastRegisterInput.StudentID != 8 || svc.lastRegisterInput.WorkshopID != 7 || svc.lastRegisterInput.IdempotencyKey != "abc-123" {
		t.Errorf("unexpected input forwarded to service: %+v", svc.lastRegisterInput)
	}

	var resp domain.Registration
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response JSON: %v", err)
	}
	if resp.ID != 42 || resp.Status != domain.RegistrationStatusActive {
		t.Errorf("unexpected response body: %+v", resp)
	}
}

func TestRegistrationHandler_Register_BadRequests(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		idemKey *string // nil = header omitted; non-nil = header explicitly set
	}{
		{
			name: "malformed json",
			body: `{"student_id":`,
		},
		{
			name: "unknown json field rejected",
			body: `{"student_id":1,"workshop_id":2,"unexpected":true}`,
		},
		{
			name: "multiple json objects rejected",
			body: `{"student_id":1,"workshop_id":2}{"student_id":3}`,
		},
		{
			name:    "explicitly blank Idempotency-Key header rejected",
			body:    `{"student_id":1,"workshop_id":2}`,
			idemKey: ptrString("   "),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := &fakeRegistrationService{}
			h := NewRegistrationHandler(svc, testLogger())

			req := httptest.NewRequest(http.MethodPost, "/v1/registrations", strings.NewReader(tc.body))
			if tc.idemKey != nil {
				req.Header.Set("Idempotency-Key", *tc.idemKey)
			}
			rec := httptest.NewRecorder()

			h.Register(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected status 400, got %d (body: %s)", rec.Code, rec.Body.String())
			}
			if svc.registerCalls != 0 {
				t.Errorf("expected service not to be called on bad request, got %d calls", svc.registerCalls)
			}

			var errResp ErrorResponse
			if err := json.NewDecoder(rec.Body).Decode(&errResp); err != nil {
				t.Fatalf("failed to decode error JSON: %v", err)
			}
			if errResp.Code != "INVALID_REQUEST" {
				t.Errorf("expected error code INVALID_REQUEST, got %q", errResp.Code)
			}
		})
	}
}

func TestRegistrationHandler_Register_ErrorMapping(t *testing.T) {
	tests := []struct {
		name           string
		svcErr         error
		wantStatus     int
		wantCode       string
		mustNotContain string
	}{
		{
			name:       "workshop full maps to 409",
			svcErr:     domain.ErrWorkshopFull,
			wantStatus: http.StatusConflict,
			wantCode:   "WORKSHOP_FULL",
		},
		{
			name:       "workshop closed maps to 409",
			svcErr:     domain.ErrWorkshopClosed,
			wantStatus: http.StatusConflict,
			wantCode:   "WORKSHOP_CLOSED",
		},
		{
			name:       "already registered maps to 409",
			svcErr:     domain.ErrAlreadyRegistered,
			wantStatus: http.StatusConflict,
			wantCode:   "ALREADY_REGISTERED",
		},
		{
			name:       "idempotency conflict maps to 409",
			svcErr:     domain.ErrIdempotencyConflict,
			wantStatus: http.StatusConflict,
			wantCode:   "IDEMPOTENCY_CONFLICT",
		},
		{
			name:       "workshop not found maps to 404",
			svcErr:     domain.ErrWorkshopNotFound,
			wantStatus: http.StatusNotFound,
			wantCode:   "WORKSHOP_NOT_FOUND",
		},
		{
			name:       "student not found maps to 400",
			svcErr:     domain.ErrStudentNotFound,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_REQUEST",
		},
		{
			name:           "unexpected database error maps to 503 without leaking SQL text",
			svcErr:         errors.New("pgx: secret internal sql constraint details"),
			wantStatus:     http.StatusServiceUnavailable,
			wantCode:       "DATABASE_UNAVAILABLE",
			mustNotContain: "secret internal sql",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := &fakeRegistrationService{
				registerFn: func(_ context.Context, _ domain.RegisterInput) (domain.Registration, error) {
					return domain.Registration{}, tc.svcErr
				},
			}
			h := NewRegistrationHandler(svc, testLogger())

			req := httptest.NewRequest(http.MethodPost, "/v1/registrations", strings.NewReader(`{"student_id":1,"workshop_id":2}`))
			rec := httptest.NewRecorder()

			h.Register(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d (body: %s)", tc.wantStatus, rec.Code, rec.Body.String())
			}

			rawBody := rec.Body.String()
			if tc.mustNotContain != "" && strings.Contains(rawBody, tc.mustNotContain) {
				t.Fatalf("response leaked internal error text: %s", rawBody)
			}

			var errResp ErrorResponse
			if err := json.Unmarshal([]byte(rawBody), &errResp); err != nil {
				t.Fatalf("failed to decode error JSON: %v", err)
			}
			if errResp.Code != tc.wantCode {
				t.Errorf("expected error code %q, got %q", tc.wantCode, errResp.Code)
			}
		})
	}
}

func TestRegistrationHandler_Cancel(t *testing.T) {
	cancelledAt := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)

	t.Run("invalid registration id returns 400", func(t *testing.T) {
		svc := &fakeRegistrationService{}
		h := NewRegistrationHandler(svc, testLogger())

		// Route through ServeMux so Go 1.22+ extracts r.PathValue("id") identically to production.
		mux := http.NewServeMux()
		mux.HandleFunc("DELETE /v1/registrations/{id}", h.Cancel)

		req := httptest.NewRequest(http.MethodDelete, "/v1/registrations/abc", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rec.Code)
		}
		if svc.cancelCalls != 0 {
			t.Errorf("expected 0 service calls for invalid id, got %d", svc.cancelCalls)
		}
	})

	t.Run("missing registration returns 404", func(t *testing.T) {
		svc := &fakeRegistrationService{
			cancelFn: func(_ context.Context, _ int64) (domain.Registration, error) {
				return domain.Registration{}, domain.ErrRegistrationNotFound
			},
		}
		h := NewRegistrationHandler(svc, testLogger())

		mux := http.NewServeMux()
		mux.HandleFunc("DELETE /v1/registrations/{id}", h.Cancel)

		req := httptest.NewRequest(http.MethodDelete, "/v1/registrations/999", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected status 404, got %d", rec.Code)
		}
	})

	t.Run("valid cancellation returns 200 and CANCELLED status", func(t *testing.T) {
		svc := &fakeRegistrationService{
			cancelFn: func(_ context.Context, id int64) (domain.Registration, error) {
				return domain.Registration{
					ID:          id,
					WorkshopID:  7,
					StudentID:   8,
					Status:      domain.RegistrationStatusCancelled,
					CancelledAt: &cancelledAt,
				}, nil
			},
		}
		h := NewRegistrationHandler(svc, testLogger())

		mux := http.NewServeMux()
		mux.HandleFunc("DELETE /v1/registrations/{id}", h.Cancel)

		req := httptest.NewRequest(http.MethodDelete, "/v1/registrations/42", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected status 200, got %d (body: %s)", rec.Code, rec.Body.String())
		}

		var resp domain.Registration
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("failed to decode JSON: %v", err)
		}
		if resp.ID != 42 || resp.Status != domain.RegistrationStatusCancelled || resp.CancelledAt == nil {
			t.Errorf("unexpected cancel response: %+v", resp)
		}
	})
}

func ptrString(s string) *string {
	return &s
}
