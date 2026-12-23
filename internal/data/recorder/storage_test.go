package recorder

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"suika/internal/biz"
	"suika/internal/conf"
)

func TestStorageRepoUsesExistingAncestorAndStatFS(t *testing.T) {
	root := t.TempDir()
	recordRoot := filepath.Join(root, "not-created", "recordings")
	repo := NewStorageRepo(&conf.Recorder{RecordRoot: recordRoot}).(*storageRepo)

	var gotPath string
	repo.statFS = func(path string) (uint64, uint64, error) {
		gotPath = path
		return 1000, 600, nil
	}
	usage, err := repo.Usage(context.Background())
	if err != nil {
		t.Fatalf("Usage() error = %v", err)
	}
	if gotPath != root {
		t.Fatalf("statfs path = %q, want existing ancestor %q", gotPath, root)
	}
	if usage.TotalBytes != 1000 || usage.AvailableBytes != 600 {
		t.Fatalf("Usage() = %+v, want total=1000 available=600", usage)
	}
}

func TestStorageRepoPropagatesErrorsAndHonorsContext(t *testing.T) {
	repo := NewStorageRepo(&conf.Recorder{RecordRoot: t.TempDir()}).(*storageRepo)
	repo.statFS = func(string) (uint64, uint64, error) {
		return 0, 0, errors.New("statfs failed")
	}
	if _, err := repo.Usage(context.Background()); err == nil {
		t.Fatal("Usage() error = nil, want statfs failure")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := repo.Usage(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Usage(canceled) error = %v, want context.Canceled", err)
	}
}

func TestStatFSReadsRealFilesystem(t *testing.T) {
	total, available, err := statFS(t.TempDir())
	if err != nil || total == 0 || available > total {
		t.Fatalf("statFS() = %d, %d, %v", total, available, err)
	}
}

func TestPumpSessionClassifiesDirectoryCreationFailure(t *testing.T) {
	repo := newTestRepo(t, nil)
	session := testSession()
	lay, err := sessionPaths(repo.recordRoot, session)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(lay.dir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lay.dir, []byte("blocking file"), 0o644); err != nil {
		t.Fatal(err)
	}

	stream := &biz.LiveStream{Body: io.NopCloser(bytes.NewReader(nil))}
	if _, err := repo.PumpSession(context.Background(), session, stream, nil); !errors.Is(err, biz.ErrStorageUnavailable) {
		t.Fatalf("PumpSession() error = %v, want ErrStorageUnavailable", err)
	}
}

func TestCloseSegmentReturnsFlushError(t *testing.T) {
	videoFile, err := os.CreateTemp(t.TempDir(), "video-*.flv")
	if err != nil {
		t.Fatal(err)
	}
	danmakuFile, err := os.CreateTemp(t.TempDir(), "danmaku-*.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	writer := bufio.NewWriterSize(videoFile, 1<<20)
	if _, err := writer.Write([]byte("pending buffered bytes")); err != nil {
		t.Fatal(err)
	}
	// 模拟底层文件在缓冲区刷新前已不可写：Flush 必须把错误交给调用方。
	if err := videoFile.Close(); err != nil {
		t.Fatal(err)
	}
	state := &pumpState{
		roomID: 42,
		layout: sessionLayout{dir: t.TempDir()},
		writer: &segmentWriter{
			videoFile:   videoFile,
			videoWriter: writer,
			danmakuFile: danmakuFile,
			videoPath:   videoFile.Name(),
			danmakuPath: danmakuFile.Name(),
			hasStart:    true,
			wallStart:   time.Now(),
		},
	}

	if err := state.closeSegment(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closeSegment() error = %v, want flush error", err)
	}
	if state.writer != nil {
		t.Fatal("closeSegment() did not clear writer after collecting error")
	}
}
