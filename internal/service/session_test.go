package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"

	v1 "suika/api/session/v1"
	"suika/internal/biz"
	"suika/internal/conf"
	"suika/internal/data/recorder"

	kratoserrors "github.com/go-kratos/kratos/v3/errors"
)

type fakeDesktop struct{ calls []string }

func (d *fakeDesktop) Reveal(path string) error {
	d.calls = append(d.calls, "reveal "+path)
	return nil
}

func (d *fakeDesktop) Open(path string) error {
	d.calls = append(d.calls, "open "+path)
	return nil
}

func TestSessionServiceListAndServeFile(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dir := filepath.Join(root, "42_tester", "2026-08-11")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	meta := `{"room_id":42,"status":"done","live_start_time":1786000000,"merged_video":"s.flv",` +
		`"segments":[{"part":1,"video":"s_part1.flv","ts_start":0,"ts_end":1500}]}`
	for name, content := range map[string]string{"s.meta.json": meta, "s.flv": "FLVDATA"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	repo := recorder.NewRecorderRepo(&conf.Recorder{RecordRoot: root})
	registry, err := biz.NewRoomRegistry(nil)
	if err != nil {
		t.Fatal(err)
	}
	desktop := &fakeDesktop{}
	svc := NewSessionService(biz.NewSessionUsecase(&biz.RepoOptions{SessionRepo: repo}, registry, biz.NewStorageGuard(nil), desktop))

	listed, err := svc.ListSessions(ctx, &v1.ListSessionsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.GetSessions()) != 1 {
		t.Fatalf("sessions = %+v, want 1", listed.GetSessions())
	}
	session := listed.GetSessions()[0]
	if session.GetStatus() != v1.SessionStatus_SESSION_STATUS_COMPLETED || session.GetDurationMs() != 1500 || session.GetSizeBytes() != 7 {
		t.Fatalf("session = %+v", session)
	}

	if _, err := svc.RetryMerge(ctx, &v1.RetryMergeRequest{Id: session.GetId()}); !kratoserrors.IsConflict(err) {
		t.Fatalf("RetryMerge(completed) = %v, want conflict", err)
	}

	if _, err := svc.RevealSessionFile(ctx, &v1.RevealSessionFileRequest{}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RevealSessionFile(ctx, &v1.RevealSessionFileRequest{Id: session.GetId(), Name: "s.flv"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.OpenSessionFile(ctx, &v1.OpenSessionFileRequest{Id: session.GetId(), Name: "s.flv"}); err != nil {
		t.Fatal(err)
	}
	// 只能打开场次文件列表内的文件。
	if _, err := svc.OpenSessionFile(ctx, &v1.OpenSessionFileRequest{Id: session.GetId(), Name: "s.meta.json"}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("OpenSessionFile(outside list) = %v, want not found", err)
	}
	video := filepath.Join(dir, "s.flv")
	if want := []string{"open " + root, "reveal " + video, "open " + video}; !slices.Equal(desktop.calls, want) {
		t.Fatalf("desktop calls = %v, want %v", desktop.calls, want)
	}

	serve := func(name string) *httptest.ResponseRecorder {
		query := url.Values{"id": {session.GetId()}, "name": {name}}
		req := httptest.NewRequest(http.MethodGet, "/v1/sessions/file?"+query.Encode(), nil)
		req.Header.Set("Range", "bytes=0-2")
		rec := httptest.NewRecorder()
		svc.ServeFile(rec, req)
		return rec
	}
	ok := serve("s.flv")
	if ok.Code != http.StatusPartialContent || ok.Body.String() != "FLV" {
		t.Fatalf("ServeFile = %d %q %v", ok.Code, ok.Body.String(), ok.Header())
	}
	// 只能读取场次文件列表内的文件。
	if rec := serve("../2026-08-11/s.meta.json"); rec.Code != http.StatusNotFound {
		t.Fatalf("ServeFile(outside list) = %d, want 404", rec.Code)
	}
}
