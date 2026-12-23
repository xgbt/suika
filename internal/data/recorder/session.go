package recorder

import (
	"cmp"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"suika/internal/biz"

	"github.com/go-kratos/kratos/v3/log"
)

// session.go 实现 biz.SessionRepo：历史场次直接扫描 meta.json，不另建索引。
// 录制中的场次对外不可见，因此与录制路径之间不需要加锁。

// sessionID 返回场次相对录制根目录的路径（斜杠分隔，不含扩展名）。
func (repo *recorderRepo) sessionID(lay sessionLayout) (string, error) {
	rel, err := filepath.Rel(repo.recordRoot, filepath.Join(lay.dir, lay.base))
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(rel), nil
}

// sessionByID 把外部传入的场次 ID 解析为布局，拒绝越出录制根目录的路径。
func (repo *recorderRepo) sessionByID(id string) (sessionLayout, *sessionMeta, error) {
	// 固定三段：房间目录/日期目录/文件名前缀。
	if !filepath.IsLocal(id) || strings.Count(id, "/") != 2 {
		return sessionLayout{}, nil, biz.ErrSessionInvalidArgument
	}
	lay := sessionLayoutFromMetaPath(filepath.Join(repo.recordRoot, id+metaExt))
	meta, err := loadMeta(lay.metaPath())
	if os.IsNotExist(err) {
		return sessionLayout{}, nil, biz.ErrSessionNotFound
	}
	if err != nil {
		return sessionLayout{}, nil, err
	}
	if meta.Status == metaStatusRecording {
		return sessionLayout{}, nil, biz.ErrSessionNotFound
	}
	return lay, meta, nil
}

func (repo *recorderRepo) RecordRoot() (string, error) {
	return repo.recordRoot, os.MkdirAll(repo.recordRoot, 0o755)
}

func (repo *recorderRepo) ListSessions(ctx context.Context, query biz.SessionQuery) ([]*biz.Session, error) {
	roomDir := "*"
	if query.RoomID != nil {
		roomDir = strconv.FormatInt(*query.RoomID, 10) + "_*"
	}
	paths, err := filepath.Glob(filepath.Join(repo.recordRoot, roomDir, "*", "*"+metaExt))
	if err != nil {
		return nil, err
	}

	var sessions []*biz.Session
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		meta, err := loadMeta(path)
		if err != nil {
			log.Warn("list sessions: unreadable meta.json", "path", path, "err", err)
			continue
		}
		if meta.Status == metaStatusRecording {
			continue
		}
		session, err := repo.toSessionDO(sessionLayoutFromMetaPath(path), meta)
		if err != nil {
			return nil, err
		}
		if query.Status == nil || session.Status == *query.Status {
			sessions = append(sessions, session)
		}
	}

	slices.SortFunc(sessions, func(a, b *biz.Session) int {
		return cmp.Or(b.LiveStartTime.Compare(a.LiveStartTime), cmp.Compare(a.ID, b.ID))
	})
	start := min(query.Offset, len(sessions))
	end := min(start+query.Limit, len(sessions))
	return sessions[start:end], nil
}

func (repo *recorderRepo) GetSession(_ context.Context, id string) (*biz.Session, error) {
	lay, meta, err := repo.sessionByID(id)
	if err != nil {
		return nil, err
	}
	return repo.toSessionDO(lay, meta)
}

func (repo *recorderRepo) DeleteSession(_ context.Context, id string) error {
	lay, meta, err := repo.sessionByID(id)
	if err != nil {
		return err
	}
	if meta.Status == metaStatusMerging {
		return biz.ErrSessionBusy
	}
	names := []string{lay.mergedVideoName(), lay.mergedDanmakuName()}
	for _, segment := range meta.Segments {
		names = append(names, segment.Video, segment.Danmaku)
	}
	for _, name := range names {
		if name == "" {
			continue
		}
		if err := os.Remove(lay.filePath(name)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	// meta.json 最后删：中途失败时场次仍可见，可再次删除。
	return os.Remove(lay.metaPath())
}

func (repo *recorderRepo) StartMerge(ctx context.Context, id string) error {
	lay, meta, err := repo.sessionByID(id)
	if err != nil {
		return err
	}
	meta.Status = metaStatusMerging
	meta.EndTime = cmp.Or(meta.EndTime, time.Now().Unix())
	if err := saveMeta(lay.metaPath(), meta); err != nil {
		return err
	}

	// 合并耗时可能远超请求超时；进程中途退出时由 RecoverPending 接手。
	go func() {
		if err := repo.finalizeSession(context.WithoutCancel(ctx), lay, meta); err != nil {
			log.Error("retry merge failed", "session", id, "err", err)
		}
	}()
	return nil
}

// toSessionDO 由 meta.json 与磁盘现存文件组装场次。
func (repo *recorderRepo) toSessionDO(lay sessionLayout, meta *sessionMeta) (*biz.Session, error) {
	id, err := repo.sessionID(lay)
	if err != nil {
		return nil, err
	}
	session := &biz.Session{
		ID:            id,
		RoomID:        meta.RoomID,
		StreamerName:  meta.RoomName,
		Title:         meta.Title,
		LiveStartTime: time.Unix(meta.LiveStartTime, 0),
		Quality:       biz.StreamQuality(meta.Quality),
		Dir:           lay.dir,
	}
	if meta.EndTime > 0 {
		session.EndTime = time.Unix(meta.EndTime, 0)
	}
	for _, e := range meta.Errors {
		session.Errors = append(session.Errors, biz.SessionError{
			Time:    time.Unix(e.Ts, 0),
			Stage:   e.Stage,
			Message: e.Msg,
		})
	}

	var videoBytes int64
	addFile := func(name string, fileType biz.SessionFileType, duration time.Duration) {
		if name == "" {
			return
		}
		path := lay.filePath(name)
		fi, err := os.Stat(path)
		if err != nil {
			return
		}
		session.Files = append(session.Files, biz.SessionFile{
			Name: name, Type: fileType, Path: path, Size: fi.Size(), Duration: duration,
		})
		session.Size += fi.Size()
		if fileType == biz.SessionFileVideo {
			videoBytes += fi.Size()
		}
	}

	for _, segment := range meta.Segments {
		session.Duration += time.Duration(segment.TsEnd-segment.TsStart) * time.Millisecond
	}
	if meta.Status == metaStatusDone {
		addFile(meta.MergedVideo, biz.SessionFileVideo, session.Duration)
		addFile(meta.MergedDanmaku, biz.SessionFileDanmaku, 0)
	} else {
		for _, segment := range meta.Segments {
			addFile(segment.Video, biz.SessionFileVideo, time.Duration(segment.TsEnd-segment.TsStart)*time.Millisecond)
			addFile(segment.Danmaku, biz.SessionFileDanmaku, 0)
		}
	}

	switch {
	case meta.Status == metaStatusMerging:
		session.Status = biz.SessionStatusMerging
	case videoBytes == 0:
		session.Status = biz.SessionStatusFailed
	case meta.Status == metaStatusDone:
		session.Status = biz.SessionStatusCompleted
	default:
		session.Status = biz.SessionStatusPartial
	}
	return session, nil
}
