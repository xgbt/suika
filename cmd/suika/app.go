package main

import (
	"io"
	"log/slog"
	"os"
	"time"

	"suika/internal/server"

	"github.com/go-kratos/kratos/contrib/otel/v3/tracing"
	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/log"
	"github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/go-kratos/kratos/v3/transport/http"

	_ "go.uber.org/automaxprocs"
)

// go build -ldflags "-X main.Version=x.y.z"
var (
	// Name 是编译产物的名称。
	Name string
	// Version 是编译产物的版本。
	Version string

	id, _ = os.Hostname()

	// appOptions 供入口在 wireApp 之前追加应用选项。
	appOptions []kratos.Option
)

func newLogger(w io.Writer) *slog.Logger {
	logger := log.NewLogger(
		slog.NewTextHandler(w, &slog.HandlerOptions{
			AddSource: true,
			Level:     slog.LevelInfo,
		}),
		log.WithExtractor(tracing.TraceAttrs),
	).With(
		slog.String("service.id", id),
		slog.String("service.name", Name),
		slog.String("service.version", Version),
	)
	log.SetDefault(logger)
	return logger
}

func newApp(logger *slog.Logger, gs *grpc.Server, hs *http.Server, daemon *server.Daemon) *kratos.App {
	return kratos.New(append([]kratos.Option{
		kratos.ID(id),
		kratos.Name(Name),
		kratos.Version(Version),
		kratos.Metadata(map[string]string{}),
		kratos.Logger(logger),
		// 超时后强制断开连接，否则未读完的视频请求会让退出一直挂起。
		kratos.StopTimeout(5 * time.Second),
		kratos.Server(
			gs,
			hs,
			daemon,
		),
	}, appOptions...)...)
}
