package biz

import (
	"context"
	"errors"
	"testing"
)

type partialSessionRepo struct{ SessionRepo }

func (partialSessionRepo) GetSession(_ context.Context, id string) (*Session, error) {
	return &Session{ID: id, RoomID: 42, Status: SessionStatusPartial}, nil
}

func TestRetryMergeRefusedWhileRoomIsLive(t *testing.T) {
	ctx := context.Background()
	reg, err := NewRoomRegistry(nil)
	if err != nil {
		t.Fatal(err)
	}
	reg.Add(Room{RoomID: 42})
	reg.ApplyRoomInfo(ctx, 42, &RoomInfo{RoomID: 42, Live: true})
	uc := NewSessionUsecase(&RepoOptions{SessionRepo: partialSessionRepo{}}, reg, newReadyStorageGuard(t), nil)

	if _, err := uc.RetryMerge(ctx, "a/b/c"); !errors.Is(err, ErrSessionRoomLive) {
		t.Fatalf("RetryMerge while live = %v, want room live", err)
	}
}
