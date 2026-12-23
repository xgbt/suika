package service

import (
	"context"
	"net/http"
	"time"

	v1 "suika/api/session/v1"
	"suika/internal/biz"

	kratoshttp "github.com/go-kratos/kratos/v3/transport/http"
	"go.einride.tech/aip/pagination"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type SessionService struct {
	v1.UnimplementedSessionServiceServer

	uc *biz.SessionUsecase
}

func NewSessionService(uc *biz.SessionUsecase) *SessionService {
	return &SessionService{uc: uc}
}

func (s *SessionService) ListSessions(ctx context.Context, req *v1.ListSessionsRequest) (*v1.ListSessionsResponse, error) {
	pageToken, err := pagination.ParsePageToken(req)
	if err != nil {
		return nil, err
	}
	if req.PageSize <= 0 {
		req.PageSize = defaultPageSize
	}
	query := biz.SessionQuery{
		RoomID: req.RoomId,
		Offset: int(pageToken.Offset),
		Limit:  int(req.PageSize),
	}
	if req.Status != nil {
		status := toSessionStatusDO(req.GetStatus())
		query.Status = &status
	}

	sessions, err := s.uc.ListSessions(ctx, query)
	if err != nil {
		return nil, err
	}
	response := &v1.ListSessionsResponse{Sessions: make([]*v1.Session, 0, len(sessions))}
	if len(sessions) >= int(req.PageSize) {
		response.NextPageToken = pageToken.Next(req).String()
	}
	for _, session := range sessions {
		response.Sessions = append(response.Sessions, toSessionDTO(session))
	}
	return response, nil
}

func (s *SessionService) GetSession(ctx context.Context, req *v1.GetSessionRequest) (*v1.GetSessionResponse, error) {
	session, err := s.uc.GetSession(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetSessionResponse{Session: toSessionDTO(session)}, nil
}

func (s *SessionService) DeleteSession(ctx context.Context, req *v1.DeleteSessionRequest) (*v1.DeleteSessionResponse, error) {
	if err := s.uc.DeleteSession(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteSessionResponse{Empty: &emptypb.Empty{}}, nil
}

func (s *SessionService) RetryMerge(ctx context.Context, req *v1.RetryMergeRequest) (*v1.RetryMergeResponse, error) {
	session, err := s.uc.RetryMerge(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.RetryMergeResponse{Session: toSessionDTO(session)}, nil
}

func (s *SessionService) RevealSessionFile(ctx context.Context, req *v1.RevealSessionFileRequest) (*v1.RevealSessionFileResponse, error) {
	if err := s.uc.RevealFile(ctx, req.GetId(), req.GetName()); err != nil {
		return nil, err
	}
	return &v1.RevealSessionFileResponse{Empty: &emptypb.Empty{}}, nil
}

func (s *SessionService) OpenSessionFile(ctx context.Context, req *v1.OpenSessionFileRequest) (*v1.OpenSessionFileResponse, error) {
	if err := s.uc.OpenFile(ctx, req.GetId(), req.GetName()); err != nil {
		return nil, err
	}
	return &v1.OpenSessionFileResponse{Empty: &emptypb.Empty{}}, nil
}

// ServeFile 处理 GET /v1/sessions/file，供内置播放器读取，支持 Range。
func (s *SessionService) ServeFile(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()
	file, err := s.uc.GetSessionFile(r.Context(), params.Get("id"), params.Get("name"))
	if err != nil {
		kratoshttp.DefaultErrorEncoder(w, r, err)
		return
	}
	contentType := "video/x-flv"
	if file.Type == biz.SessionFileDanmaku {
		contentType = "application/x-ndjson"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	http.ServeFile(w, r, file.Path)
}

func toSessionStatusDO(status v1.SessionStatus) biz.SessionStatus {
	switch status {
	case v1.SessionStatus_SESSION_STATUS_MERGING:
		return biz.SessionStatusMerging
	case v1.SessionStatus_SESSION_STATUS_COMPLETED:
		return biz.SessionStatusCompleted
	case v1.SessionStatus_SESSION_STATUS_PARTIAL:
		return biz.SessionStatusPartial
	case v1.SessionStatus_SESSION_STATUS_FAILED:
		return biz.SessionStatusFailed
	default:
		return biz.SessionStatusUnknown
	}
}

func toSessionStatusDTO(status biz.SessionStatus) v1.SessionStatus {
	switch status {
	case biz.SessionStatusMerging:
		return v1.SessionStatus_SESSION_STATUS_MERGING
	case biz.SessionStatusCompleted:
		return v1.SessionStatus_SESSION_STATUS_COMPLETED
	case biz.SessionStatusPartial:
		return v1.SessionStatus_SESSION_STATUS_PARTIAL
	case biz.SessionStatusFailed:
		return v1.SessionStatus_SESSION_STATUS_FAILED
	default:
		return v1.SessionStatus_SESSION_STATUS_UNSPECIFIED
	}
}

func toSessionDTO(session *biz.Session) *v1.Session {
	out := &v1.Session{
		Id:            session.ID,
		RoomId:        session.RoomID,
		StreamerName:  session.StreamerName,
		Title:         session.Title,
		LiveStartTime: toTimestamp(session.LiveStartTime),
		EndTime:       toTimestamp(session.EndTime),
		Status:        toSessionStatusDTO(session.Status),
		QualityQn:     session.Quality.Qn,
		QualityDesc:   session.Quality.Desc,
		DurationMs:    session.Duration.Milliseconds(),
		SizeBytes:     session.Size,
		Dir:           session.Dir,
	}
	for _, file := range session.Files {
		fileType := v1.FileType_FILE_TYPE_VIDEO
		if file.Type == biz.SessionFileDanmaku {
			fileType = v1.FileType_FILE_TYPE_DANMAKU
		}
		out.Files = append(out.Files, &v1.SessionFile{
			Name:       file.Name,
			Type:       fileType,
			Path:       file.Path,
			SizeBytes:  file.Size,
			DurationMs: file.Duration.Milliseconds(),
		})
	}
	for _, e := range session.Errors {
		out.Errors = append(out.Errors, &v1.SessionError{
			Time:    toTimestamp(e.Time),
			Stage:   e.Stage,
			Message: e.Message,
		})
	}
	return out
}

func toTimestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}
