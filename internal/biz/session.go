package biz

import (
	"context"
	"time"

	v1 "suika/api/session/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

var (
	ErrSessionNotFound        = errors.NotFound(v1.ErrorReason_ERROR_REASON_NOT_FOUND.String(), "session not found")
	ErrSessionInvalidArgument = errors.BadRequest(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT.String(), "invalid session argument")
	ErrSessionBusy            = errors.Conflict(v1.ErrorReason_ERROR_REASON_FAILED_PRECONDITION.String(), "session is being merged")
	ErrSessionRoomLive        = errors.Conflict(v1.ErrorReason_ERROR_REASON_FAILED_PRECONDITION.String(), "room is live, retry after the broadcast ends")
	ErrSessionNotRetryable    = errors.Conflict(v1.ErrorReason_ERROR_REASON_FAILED_PRECONDITION.String(), "session has no pending merge")
	ErrSessionStorageBlocked  = errors.Conflict(v1.ErrorReason_ERROR_REASON_FAILED_PRECONDITION.String(), "storage is blocked, free up disk space first")
)

type SessionStatus int

const (
	SessionStatusUnknown   SessionStatus = iota // 未知状态
	SessionStatusMerging                        // 正在合并分段
	SessionStatusCompleted                      // 录制并合并成功
	SessionStatusPartial                        // 尚未合并，分段保留，可重试
	SessionStatusFailed                         // 没有可用的视频文件
)

type SessionFileType int

const (
	SessionFileVideo SessionFileType = iota + 1
	SessionFileDanmaku
)

// SessionFile 是场次内一个现存文件。
type SessionFile struct {
	Name     string
	Type     SessionFileType
	Path     string
	Size     int64
	Duration time.Duration // 仅视频文件，未知为 0
}

// SessionError 是录制或合并过程中记录的错误。
type SessionError struct {
	Time    time.Time
	Stage   string
	Message string
}

// Session 是历史场次的领域对象。
type Session struct {
	ID            string // 场次相对录制根目录的路径（不含扩展名）
	RoomID        int64
	StreamerName  string
	Title         string
	LiveStartTime time.Time
	EndTime       time.Time // 未收尾为零值
	Status        SessionStatus
	Quality       StreamQuality
	Duration      time.Duration
	Size          int64 // 全部现存文件的总字节数
	Dir           string
	Files         []SessionFile
	Errors        []SessionError
}

// SessionQuery 场次列表查询条件
type SessionQuery struct {
	RoomID *int64
	Status *SessionStatus
	Offset int
	Limit  int
}

// SessionRepo 是历史场次的存储接口，实际由 RecorderRepo 实现。录制中的场次不可见。
type SessionRepo interface {
	// ListSessions 按开播时间倒序返回场次。
	ListSessions(context.Context, SessionQuery) ([]*Session, error)
	GetSession(ctx context.Context, id string) (*Session, error)
	// DeleteSession 删除场次的全部文件；场次正在合并时返回 ErrSessionBusy。
	DeleteSession(ctx context.Context, id string) error
	// StartMerge 在后台合并场次分段，立即返回。
	StartMerge(ctx context.Context, id string) error
	// RecordRoot 返回录制根目录，不存在时创建。
	RecordRoot() (string, error)
}

// Desktop 调用后端所在机器的桌面环境。
type Desktop interface {
	// Reveal 在文件管理器中定位文件。
	Reveal(path string) error
	// Open 用默认程序打开文件或目录。
	Open(path string) error
}

type SessionUsecase struct {
	opts     *RepoOptions
	registry *RoomRegistry
	storage  *StorageGuard
	desktop  Desktop
}

func NewSessionUsecase(opts *RepoOptions, reg *RoomRegistry, storage *StorageGuard, desktop Desktop) *SessionUsecase {
	return &SessionUsecase{opts: opts, registry: reg, storage: storage, desktop: desktop}
}

// RevealFile 在文件管理器中定位场次文件；id 为空时打开录制根目录。
func (uc *SessionUsecase) RevealFile(ctx context.Context, id, name string) error {
	if id == "" {
		root, err := uc.opts.SessionRepo.RecordRoot()
		if err != nil {
			return err
		}
		return uc.desktop.Open(root)
	}
	file, err := uc.GetSessionFile(ctx, id, name)
	if err != nil {
		return err
	}
	return uc.desktop.Reveal(file.Path)
}

// OpenFile 用默认程序打开场次文件。
func (uc *SessionUsecase) OpenFile(ctx context.Context, id, name string) error {
	file, err := uc.GetSessionFile(ctx, id, name)
	if err != nil {
		return err
	}
	return uc.desktop.Open(file.Path)
}

func (uc *SessionUsecase) ListSessions(ctx context.Context, query SessionQuery) ([]*Session, error) {
	return uc.opts.SessionRepo.ListSessions(ctx, query)
}

func (uc *SessionUsecase) GetSession(ctx context.Context, id string) (*Session, error) {
	return uc.opts.SessionRepo.GetSession(ctx, id)
}

// GetSessionFile 返回场次内名为 name 的文件。
func (uc *SessionUsecase) GetSessionFile(ctx context.Context, id, name string) (*SessionFile, error) {
	session, err := uc.opts.SessionRepo.GetSession(ctx, id)
	if err != nil {
		return nil, err
	}
	for _, file := range session.Files {
		if file.Name == name {
			return &file, nil
		}
	}
	return nil, ErrSessionNotFound
}

func (uc *SessionUsecase) DeleteSession(ctx context.Context, id string) error {
	return uc.opts.SessionRepo.DeleteSession(ctx, id)
}

// RetryMerge 对尚未合并的场次重新发起合并。
func (uc *SessionUsecase) RetryMerge(ctx context.Context, id string) (*Session, error) {
	session, err := uc.opts.SessionRepo.GetSession(ctx, id)
	if err != nil {
		return nil, err
	}
	if session.Status != SessionStatusPartial {
		return nil, ErrSessionNotRetryable
	}
	// 同一场直播可能续录进本场次，在播时合并会覆盖新分段的记录。
	if uc.registry.runtime(session.RoomID).LiveStatus == LiveStatusOnAir {
		return nil, ErrSessionRoomLive
	}
	if uc.storage.Snapshot().Blocked() {
		return nil, ErrSessionStorageBlocked
	}
	if err := uc.opts.SessionRepo.StartMerge(ctx, id); err != nil {
		return nil, err
	}
	return uc.opts.SessionRepo.GetSession(ctx, id)
}
