package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

// fakeWorkshopRepo is an in-memory test double for WorkshopRepository.
// Each test overrides only the function fields it cares about and inspects call counters.
type fakeWorkshopRepo struct {
	listFn      func(ctx context.Context) ([]domain.Workshop, error)
	getByIDFn   func(ctx context.Context, id int64) (domain.Workshop, error)
	createFn    func(ctx context.Context, input domain.CreateWorkshopInput) (domain.Workshop, error)
	listCalls   int
	createCalls int
}

func (f *fakeWorkshopRepo) List(ctx context.Context) ([]domain.Workshop, error) {
	f.listCalls++
	if f.listFn != nil {
		return f.listFn(ctx)
	}
	return nil, nil
}

func (f *fakeWorkshopRepo) GetByID(ctx context.Context, id int64) (domain.Workshop, error) {
	if f.getByIDFn != nil {
		return f.getByIDFn(ctx, id)
	}
	return domain.Workshop{}, domain.ErrWorkshopNotFound
}

func (f *fakeWorkshopRepo) Create(ctx context.Context, input domain.CreateWorkshopInput) (domain.Workshop, error) {
	f.createCalls++
	if f.createFn != nil {
		return f.createFn(ctx, input)
	}
	return domain.Workshop{}, nil
}

// fakeWorkshopCache is an in-memory test double for WorkshopCache.
type fakeWorkshopCache struct {
	getListFn         func(ctx context.Context) ([]domain.Workshop, bool, error)
	setListFn         func(ctx context.Context, workshops []domain.Workshop) error
	getByIDFn         func(ctx context.Context, id int64) (domain.Workshop, bool, error)
	setByIDFn         func(ctx context.Context, w domain.Workshop) error
	invalidateFn      func(ctx context.Context, workshopID int64) error
	setListCalls      int
	invalidateCalls   int
	lastInvalidatedID int64
}

func (f *fakeWorkshopCache) GetList(ctx context.Context) ([]domain.Workshop, bool, error) {
	if f.getListFn != nil {
		return f.getListFn(ctx)
	}
	return nil, false, nil
}

func (f *fakeWorkshopCache) SetList(ctx context.Context, workshops []domain.Workshop) error {
	f.setListCalls++
	if f.setListFn != nil {
		return f.setListFn(ctx, workshops)
	}
	return nil
}

func (f *fakeWorkshopCache) GetByID(ctx context.Context, id int64) (domain.Workshop, bool, error) {
	if f.getByIDFn != nil {
		return f.getByIDFn(ctx, id)
	}
	return domain.Workshop{}, false, nil
}

func (f *fakeWorkshopCache) SetByID(ctx context.Context, w domain.Workshop) error {
	if f.setByIDFn != nil {
		return f.setByIDFn(ctx, w)
	}
	return nil
}

func (f *fakeWorkshopCache) Invalidate(ctx context.Context, workshopID int64) error {
	f.invalidateCalls++
	f.lastInvalidatedID = workshopID
	if f.invalidateFn != nil {
		return f.invalidateFn(ctx, workshopID)
	}
	return nil
}

// discardLogger silences expected WARN logs during tests so `go test` output stays clean.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestWorkshopService_Create_Validation(t *testing.T) {
	validStart := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name  string
		input domain.CreateWorkshopInput
	}{
		{
			name: "empty title",
			input: domain.CreateWorkshopInput{
				Title:    "   ",
				Location: "Hall A",
				StartsAt: validStart,
				Capacity: 10,
			},
		},
		{
			name: "empty location",
			input: domain.CreateWorkshopInput{
				Title:    "Intro to Go",
				Location: "",
				StartsAt: validStart,
				Capacity: 10,
			},
		},
		{
			name: "missing starts_at",
			input: domain.CreateWorkshopInput{
				Title:    "Intro to Go",
				Location: "Hall A",
				Capacity: 10,
			},
		},
		{
			name: "zero capacity",
			input: domain.CreateWorkshopInput{
				Title:    "Intro to Go",
				Location: "Hall A",
				StartsAt: validStart,
				Capacity: 0,
			},
		},
		{
			name: "negative capacity",
			input: domain.CreateWorkshopInput{
				Title:    "Intro to Go",
				Location: "Hall A",
				StartsAt: validStart,
				Capacity: -5,
			},
		},
		{
			name: "unsupported status",
			input: domain.CreateWorkshopInput{
				Title:    "Intro to Go",
				Location: "Hall A",
				StartsAt: validStart,
				Capacity: 10,
				Status:   "PENDING",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeWorkshopRepo{}
			cache := &fakeWorkshopCache{}
			svc := NewWorkshopService(repo, cache, discardLogger(), nil)

			_, err := svc.Create(context.Background(), tc.input)
			if !errors.Is(err, domain.ErrInvalidInput) {
				t.Fatalf("expected ErrInvalidInput, got %v", err)
			}
			if repo.createCalls != 0 {
				t.Fatalf("expected repo.Create not to be called on invalid input, got %d calls", repo.createCalls)
			}
			if cache.invalidateCalls != 0 {
				t.Fatalf("expected cache.Invalidate not to be called on invalid input, got %d calls", cache.invalidateCalls)
			}
		})
	}
}

func TestWorkshopService_Create_DefaultsStatusAndInvalidatesCache(t *testing.T) {
	validStart := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

	var capturedInput domain.CreateWorkshopInput
	repo := &fakeWorkshopRepo{
		createFn: func(_ context.Context, input domain.CreateWorkshopInput) (domain.Workshop, error) {
			capturedInput = input
			return domain.Workshop{
				ID:             42,
				Title:          input.Title,
				Location:       input.Location,
				StartsAt:       input.StartsAt,
				Status:         input.Status,
				Capacity:       input.Capacity,
				AvailableSeats: input.Capacity,
			}, nil
		},
	}
	cache := &fakeWorkshopCache{}
	svc := NewWorkshopService(repo, cache, discardLogger(), nil)

	got, err := svc.Create(context.Background(), domain.CreateWorkshopInput{
		Title:    "  Intro to Go  ",
		Location: "  Lab 101 ",
		StartsAt: validStart,
		Capacity: 20,
		Status:   "", // omitted on purpose to verify default OPEN
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if capturedInput.Title != "Intro to Go" {
		t.Errorf("expected trimmed title %q, got %q", "Intro to Go", capturedInput.Title)
	}
	if capturedInput.Location != "Lab 101" {
		t.Errorf("expected trimmed location %q, got %q", "Lab 101", capturedInput.Location)
	}
	if capturedInput.Status != domain.WorkshopStatusOpen {
		t.Errorf("expected default status %q, got %q", domain.WorkshopStatusOpen, capturedInput.Status)
	}
	if got.ID != 42 {
		t.Errorf("expected created workshop ID 42, got %d", got.ID)
	}
	if cache.invalidateCalls != 1 || cache.lastInvalidatedID != 42 {
		t.Errorf("expected cache invalidation once for workshop 42, got calls=%d id=%d",
			cache.invalidateCalls, cache.lastInvalidatedID)
	}
}

func TestWorkshopService_List_CacheAside(t *testing.T) {
	sample := []domain.Workshop{
		{ID: 1, Title: "Intro to Go", Capacity: 10, AvailableSeats: 8},
	}

	t.Run("cache hit returns cached workshops without querying postgres", func(t *testing.T) {
		repo := &fakeWorkshopRepo{}
		cache := &fakeWorkshopCache{
			getListFn: func(_ context.Context) ([]domain.Workshop, bool, error) {
				return sample, true, nil
			},
		}
		svc := NewWorkshopService(repo, cache, discardLogger(), nil)

		got, err := svc.List(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(got) != 1 || got[0].ID != 1 {
			t.Fatalf("unexpected workshops returned: %+v", got)
		}
		if repo.listCalls != 0 {
			t.Fatalf("expected 0 DB calls on cache hit, got %d", repo.listCalls)
		}
	})

	t.Run("cache miss queries postgres and populates cache", func(t *testing.T) {
		repo := &fakeWorkshopRepo{
			listFn: func(_ context.Context) ([]domain.Workshop, error) {
				return sample, nil
			},
		}
		cache := &fakeWorkshopCache{} // default GetList returns (nil, false, nil) -> cache miss
		svc := NewWorkshopService(repo, cache, discardLogger(), nil)

		got, err := svc.List(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("expected 1 workshop, got %d", len(got))
		}
		if repo.listCalls != 1 {
			t.Errorf("expected 1 DB call on cache miss, got %d", repo.listCalls)
		}
		if cache.setListCalls != 1 {
			t.Errorf("expected 1 cache write after miss, got %d", cache.setListCalls)
		}
	})

	t.Run("redis failure degrades gracefully to postgres", func(t *testing.T) {
		repo := &fakeWorkshopRepo{
			listFn: func(_ context.Context) ([]domain.Workshop, error) {
				return sample, nil
			},
		}
		cache := &fakeWorkshopCache{
			getListFn: func(_ context.Context) ([]domain.Workshop, bool, error) {
				return nil, false, errors.New("dial tcp 127.0.0.1:6379: connection refused")
			},
		}
		svc := NewWorkshopService(repo, cache, discardLogger(), nil)

		got, err := svc.List(context.Background())
		if err != nil {
			t.Fatalf("expected graceful fallback with nil error, got %v", err)
		}
		if len(got) != 1 || got[0].ID != 1 {
			t.Fatalf("expected workshops from postgres fallback, got %+v", got)
		}
		if repo.listCalls != 1 {
			t.Errorf("expected 1 DB fallback call, got %d", repo.listCalls)
		}
	})
}
