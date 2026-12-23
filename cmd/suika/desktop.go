//go:build desktop

// 桌面应用入口：后端监听本机随机端口，Wails 窗口直接加载它。
package main

import (
	"context"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"suika/internal/conf"
	"suika/web"

	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/file"
	"github.com/go-kratos/kratos/v3/log"
	"github.com/godbus/dbus/v5"
	"github.com/wailsapp/wails/v3/pkg/application"
	"github.com/wailsapp/wails/v3/pkg/events"
)

// 页面只能请求外壳用系统浏览器打开直播间。
var liveRoomURL = regexp.MustCompile(`^https://live\.bilibili\.com/\d+$`)

func main() {
	if err := run(); err != nil {
		log.Error("desktop app failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	assets, err := web.Assets()
	if err != nil {
		return err
	}
	icon, err := fs.ReadFile(assets, "appicon.png")
	if err != nil {
		return err
	}
	trayIcon, err := fs.ReadFile(assets, "tray.png")
	if err != nil {
		return err
	}
	// macOS 菜单栏使用单色模板图标以适配深浅色与高亮状态。
	if runtime.GOOS == "darwin" {
		if trayIcon, err = fs.ReadFile(assets, "tray-template.png"); err != nil {
			return err
		}
	}

	var (
		app      *application.App
		window   *application.WebviewWindow
		shutdown = func() {}
	)
	show := func() {
		if window != nil {
			window.Show()
			window.UnMinimise()
			window.Focus()
		}
	}

	// 单实例检查在 New 内完成，须先于后端启动，避免第二个实例重复录制。
	app = application.New(application.Options{
		Name: "Suika",
		Icon: icon,
		SingleInstance: &application.SingleInstanceOptions{
			UniqueID:               "io.github.xgbt.suika",
			OnSecondInstanceLaunch: func(application.SecondInstanceData) { show() },
		},
		DisableDefaultSignalHandler: true, // 信号由 Kratos 处理
		RawMessageHandler: func(_ application.Window, message string, _ *application.OriginInfo) {
			if liveRoomURL.MatchString(message) {
				if err := app.Browser.OpenURL(message); err != nil {
					log.Error("open live room failed", "url", message, "err", err)
				}
			}
		},
		// macOS 退出时进程直接结束，收尾只能放在这里。
		OnShutdown: func() { shutdown() },
	})

	configDir, err := os.UserConfigDir()
	if err != nil {
		return err
	}
	dataDir := filepath.Join(configDir, "Suika")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	// 图形界面没有控制台，日志写文件，保留上一次运行的一份。
	logPath := filepath.Join(dataDir, "suika.log")
	_ = os.Rename(logPath, logPath+".old")
	logFile, err := os.Create(logPath)
	if err != nil {
		return err
	}
	// 不关闭：main 还要在 run 返回后写入错误，进程退出时由系统回收。
	logger := newLogger(logFile)

	bc, err := loadDesktopConfig(dataDir)
	if err != nil {
		return err
	}

	ready := make(chan string, 1)
	appOptions = []kratos.Option{kratos.AfterStart(func(ctx context.Context) error {
		info, _ := kratos.FromContext(ctx)
		for _, endpoint := range info.Endpoint() {
			if u, err := url.Parse(endpoint); err == nil && u.Scheme == "http" {
				ready <- "http://" + u.Host + "/"
				return nil
			}
		}
		return fmt.Errorf("no http endpoint in %v", info.Endpoint())
	})}
	backend, cleanup, err := wireApp(bc.Server, bc.Data, bc.Recorder, logger, assets)
	if err != nil {
		return err
	}

	stopped := make(chan struct{})
	var backendErr error
	go func() {
		defer close(stopped)
		if backendErr = backend.Run(); backendErr != nil {
			log.Error("backend stopped", "err", backendErr)
		}
	}()
	shutdown = func() {
		if err := backend.Stop(); err != nil {
			log.Error("stop backend failed", "err", err)
		}
		<-stopped
		cleanup()
	}

	var startURL string
	select {
	case startURL = <-ready:
	case <-stopped:
		cleanup()
		return backendErr
	}

	window = app.Window.NewWithOptions(application.WebviewWindowOptions{
		Title:     "Suika",
		Width:     1200,
		Height:    800,
		MinWidth:  900,
		MinHeight: 600,
		URL:       startURL,
	})
	// 关闭窗口只隐藏，录制在后台继续；从托盘、Dock 或再次启动应用可唤回。
	if hasTray() {
		window.RegisterHook(events.Common.WindowClosing, func(e *application.WindowEvent) {
			window.Hide()
			e.Cancel()
		})
	}

	menu := app.NewMenu()
	menu.Add("打开 Suika").OnClick(func(*application.Context) { show() })
	menu.Add("退出").OnClick(func(*application.Context) { app.Quit() })
	tray := app.SystemTray.New()
	if runtime.GOOS == "darwin" {
		tray.SetTemplateIcon(trayIcon)
	} else {
		tray.SetIcon(trayIcon)
	}
	tray.SetTooltip("Suika")
	tray.SetMenu(menu)

	go func() {
		<-stopped
		app.Quit()
	}()
	return app.Run()
}

// hasTray 报告隐藏窗口后能否从托盘退出；原版 GNOME 等没有托盘宿主。
func hasTray() bool {
	if runtime.GOOS != "linux" {
		return true
	}
	conn, err := dbus.SessionBus()
	if err != nil {
		return false
	}
	var owned bool
	err = conn.BusObject().Call("org.freedesktop.DBus.NameHasOwner", 0, "org.kde.StatusNotifierWatcher").Store(&owned)
	return err == nil && owned
}

// loadDesktopConfig 读取可选的用户配置；监听地址固定为本机随机端口。
func loadDesktopConfig(dir string) (*conf.Bootstrap, error) {
	bc := &conf.Bootstrap{}
	path := filepath.Join(dir, "config.yaml")
	if _, err := os.Stat(path); err == nil {
		c := config.New(config.WithSource(file.NewSource(path)))
		defer c.Close()
		if err := c.Load(); err != nil {
			return nil, err
		}
		if err := c.Scan(bc); err != nil {
			return nil, err
		}
	}
	bc.Server = &conf.Server{
		Http: &conf.Server_HTTP{Addr: "127.0.0.1:0"},
		Grpc: &conf.Server_GRPC{Addr: "127.0.0.1:0"},
	}
	return bc, nil
}
