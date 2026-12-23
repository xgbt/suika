package recorder

import (
	"context"
	"errors"
	"os"
	"testing"

	"suika/internal/biz"
	"suika/internal/data/flv"
)

func mergeSource(t *testing.T) []byte {
	t.Helper()
	_, videoSeq, _ := testInitTags()
	return buildFLVStream(t, videoSeq, &flv.Tag{Type: flv.TagVideo, Timestamp: 40, Data: []byte{0x17, 1, 0, 0, 0, 9}})
}

func setMetaStatus(t *testing.T, metaPath, status string) {
	t.Helper()
	if err := updateMeta(metaPath, func(meta *sessionMeta) { meta.Status = status }); err != nil {
		t.Fatal(err)
	}
}

func listSessions(t *testing.T, repo *recorderRepo, query biz.SessionQuery) []*biz.Session {
	t.Helper()
	query.Limit = 10
	sessions, err := repo.ListSessions(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	return sessions
}

func TestSessionHiddenWhileRecording(t *testing.T) {
	repo := newTestRepo(t, nil)
	lay, _ := seedMergeSession(t, repo, mergeSource(t))
	id, err := repo.sessionID(lay)
	if err != nil {
		t.Fatal(err)
	}

	if got := listSessions(t, repo, biz.SessionQuery{}); len(got) != 0 {
		t.Fatalf("sessions = %d, want 0", len(got))
	}
	if err := repo.DeleteSession(context.Background(), id); !errors.Is(err, biz.ErrSessionNotFound) {
		t.Fatalf("DeleteSession while recording = %v, want not found", err)
	}
}

func TestSessionRetryMergeThenDelete(t *testing.T) {
	ctx := context.Background()
	repo := newTestRepo(t, nil)
	lay, metaPath := seedMergeSession(t, repo, mergeSource(t))
	setMetaStatus(t, metaPath, metaStatusPartial)

	sessions := listSessions(t, repo, biz.SessionQuery{})
	if len(sessions) != 1 || sessions[0].Status != biz.SessionStatusPartial {
		t.Fatalf("sessions = %+v, want one partial", sessions)
	}
	id := sessions[0].ID

	if err := repo.StartMerge(ctx, id); err != nil {
		t.Fatal(err)
	}
	// 弹幕分段是后台合并最后删除的文件。
	waitUntil(t, "merge", func() bool {
		_, err := os.Stat(lay.segmentDanmakuPath(1))
		return os.IsNotExist(err)
	})
	completed := biz.SessionStatusCompleted
	sessions = listSessions(t, repo, biz.SessionQuery{Status: &completed})
	if len(sessions) != 1 || len(sessions[0].Files) == 0 || sessions[0].Files[0].Name != lay.mergedVideoName() {
		t.Fatalf("sessions = %+v, want merged video", sessions)
	}

	if err := repo.DeleteSession(ctx, id); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(lay.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("left files: %v", entries)
	}
	if _, err := repo.GetSession(ctx, id); !errors.Is(err, biz.ErrSessionNotFound) {
		t.Fatalf("GetSession after delete = %v, want not found", err)
	}
}

func TestSessionMergingCannotBeDeleted(t *testing.T) {
	repo := newTestRepo(t, nil)
	_, metaPath := seedMergeSession(t, repo, mergeSource(t))
	setMetaStatus(t, metaPath, metaStatusMerging)

	session := listSessions(t, repo, biz.SessionQuery{})[0]
	if err := repo.DeleteSession(context.Background(), session.ID); !errors.Is(err, biz.ErrSessionBusy) {
		t.Fatalf("DeleteSession while merging = %v, want busy", err)
	}
}

func TestSessionWithoutVideoIsFailed(t *testing.T) {
	repo := newTestRepo(t, nil)
	_, metaPath := seedMergeSession(t, repo, nil)
	setMetaStatus(t, metaPath, metaStatusPartial)

	if got := listSessions(t, repo, biz.SessionQuery{})[0].Status; got != biz.SessionStatusFailed {
		t.Fatalf("status = %v, want failed", got)
	}
	other := int64(7)
	if got := listSessions(t, repo, biz.SessionQuery{RoomID: &other}); len(got) != 0 {
		t.Fatalf("ListSessions(other room) = %v", got)
	}
}

func TestSessionIDRejectsPathEscape(t *testing.T) {
	repo := newTestRepo(t, nil)
	for _, id := range []string{"", "../a/b", "/a/b/c", "a/../../b", "a/b"} {
		if _, err := repo.GetSession(context.Background(), id); !errors.Is(err, biz.ErrSessionInvalidArgument) {
			t.Errorf("GetSession(%q) = %v, want invalid argument", id, err)
		}
	}
}
