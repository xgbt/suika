package biz

import (
	"context"
	stderrors "errors"
	"sync"
	"testing"
)

type fakeStorageRepo struct {
	mu    sync.Mutex
	usage StorageUsage
	err   error
	calls int
}

func (r *fakeStorageRepo) Usage(context.Context) (StorageUsage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return r.usage, r.err
}

func (r *fakeStorageRepo) set(total, available uint64, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.usage = StorageUsage{TotalBytes: total, AvailableBytes: available}
	r.err = err
}

func newReadyStorageGuard(t *testing.T) *StorageGuard {
	t.Helper()
	repo := &fakeStorageRepo{usage: StorageUsage{TotalBytes: 1000, AvailableBytes: 100}}
	guard := NewStorageGuard(repo)
	if guard.Refresh(context.Background()).Blocked() {
		t.Fatal("ready storage fixture unexpectedly blocked")
	}
	return guard
}

func TestStorageGuardThresholdAndTransitions(t *testing.T) {
	repo := &fakeStorageRepo{}
	guard := NewStorageGuard(repo)
	if guard.CanRecord() {
		t.Fatal("unchecked storage guard allowed recording")
	}

	changes, unsubscribe := guard.Subscribe()
	defer unsubscribe()

	// 恰好 5% 阻塞；高于 5% 才放行。
	repo.set(1000, 50, nil)
	got := guard.Refresh(context.Background())
	if got.State != StorageStateLowSpace || !got.Blocked() || got.AvailablePercent != 5 {
		t.Fatalf("5%% snapshot = %+v, want low space at 5%%", got)
	}
	select {
	case <-changes:
	default:
		t.Fatal("blocking transition did not notify subscribers")
	}

	repo.set(1000, 51, nil)
	got = guard.Refresh(context.Background())
	if got.State != StorageStateReady || got.Blocked() {
		t.Fatalf("5.1%% snapshot = %+v, want ready", got)
	}
	select {
	case <-changes:
	default:
		t.Fatal("ready transition did not notify subscribers")
	}

	// 非整百容量按整除后的 5% 阈值比较。
	repo.set(25, 1, nil)
	if got = guard.Refresh(context.Background()); got.State != StorageStateLowSpace {
		t.Fatalf("1/25 snapshot = %+v, want low space", got)
	}
	repo.set(25, 2, nil)
	if got = guard.Refresh(context.Background()); got.State != StorageStateReady {
		t.Fatalf("2/25 snapshot = %+v, want ready", got)
	}
}

func TestStorageGuardFailsClosedOnUnavailable(t *testing.T) {
	repo := &fakeStorageRepo{}
	guard := NewStorageGuard(repo)

	repo.set(1000, 500, nil)
	guard.Refresh(context.Background())

	repo.set(0, 0, stderrors.New("statfs failed"))
	got := guard.Refresh(context.Background())
	if got.State != StorageStateUnavailable || !got.Blocked() {
		t.Fatalf("failed check snapshot = %+v, want unavailable and blocked", got)
	}
	if got.Message == "" || got.CheckedAt.IsZero() {
		t.Fatalf("failed check missing diagnostics: %+v", got)
	}

	repo.set(0, 0, nil)
	if got = guard.Refresh(context.Background()); got.State != StorageStateUnavailable {
		t.Fatalf("zero capacity snapshot = %+v, want unavailable", got)
	}
}
