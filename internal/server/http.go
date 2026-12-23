package server

import (
	"io/fs"
	nethttp "net/http"
	"time"

	accountv1 "suika/api/account/v1"
	v1 "suika/api/room/v1"
	sessionv1 "suika/api/session/v1"
	"suika/internal/conf"
	"suika/internal/middleware"
	"suika/internal/service"

	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/middleware/validate"
	"github.com/go-kratos/kratos/v3/transport/http"

	"go.einride.tech/aip/fieldbehavior"
	"google.golang.org/protobuf/proto"
)

// NewHTTPServer 创建 HTTP 服务器；assets 非 nil 时同时托管前端页面。
func NewHTTPServer(c *conf.Server, room *service.RoomService, account *service.AccountService, session *service.SessionService, assets fs.FS) *http.Server {
	opts := []http.ServerOption{
		// 服务无鉴权：拒绝跨站写请求，防止任意网页操作本地服务。
		http.Filter(
			nethttp.NewCrossOriginProtection().Handler,
			middleware.LoopbackHost(c.GetHttp().GetAddr()),
		),
		http.Timeout(15 * time.Second),
		http.Middleware(
			recovery.Recovery(),
			validate.Validator(func(req any) error {
				if msg, ok := req.(proto.Message); ok {
					if err := fieldbehavior.ValidateRequiredFields(msg); err != nil {
						return err
					}
				}
				return nil
			}),
		),
	}
	if addr := c.GetHttp().GetAddr(); addr != "" {
		opts = append(opts, http.Address(addr))
	}
	srv := http.NewServer(opts...)
	v1.RegisterRoomServiceHTTPServer(srv, room)
	accountv1.RegisterAccountServiceHTTPServer(srv, account)
	sessionv1.RegisterSessionServiceHTTPServer(srv, session)
	srv.HandleFunc("/v1/sessions/file", session.ServeFile)
	if assets != nil {
		srv.HandlePrefix("/", nethttp.FileServerFS(assets))
	}
	return srv
}
