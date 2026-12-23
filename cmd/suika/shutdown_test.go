//go:build !desktop

package main

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"suika/internal/conf"

	"github.com/go-kratos/kratos/v3"
)

func TestStopWithStalledDownload(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "42_tester", "2026-08-11")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	meta := `{"room_id":42,"status":"done","merged_video":"s.flv"}`
	if err := os.WriteFile(filepath.Join(dir, "s.meta.json"), []byte(meta), 0o644); err != nil {
		t.Fatal(err)
	}
	// 文件须远大于套接字缓冲，响应才会停在写阻塞上。
	video := filepath.Join(dir, "s.flv")
	if err := os.WriteFile(video, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(video, 64<<20); err != nil {
		t.Fatal(err)
	}

	endpoint := make(chan string, 1)
	appOptions = []kratos.Option{kratos.AfterStart(func(ctx context.Context) error {
		info, _ := kratos.FromContext(ctx)
		for _, e := range info.Endpoint() {
			if u, err := url.Parse(e); err == nil && u.Scheme == "http" {
				endpoint <- u.String()
			}
		}
		return nil
	})}
	app, cleanup, err := wireApp(
		&conf.Server{Http: &conf.Server_HTTP{Addr: "127.0.0.1:0"}, Grpc: &conf.Server_GRPC{Addr: "127.0.0.1:0"}},
		&conf.Data{Database: &conf.Data_Database{Source: filepath.Join(t.TempDir(), "test.db")}},
		&conf.Recorder{RecordRoot: root},
		newLogger(io.Discard),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	stopped := make(chan error, 1)
	go func() { stopped <- app.Run() }()

	query := url.Values{"id": {"42_tester/2026-08-11/s"}, "name": {"s.flv"}}
	resp, err := http.Get(<-endpoint + "/v1/sessions/file?" + query.Encode())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}

	if err := app.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("app did not stop with a stalled download")
	}
}
