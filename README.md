<p align="center">
  <img src="web/public/appicon.png" width="120" alt="Suika logo">
</p>

<h1 align="center">Suika</h1>

<p align="center">简单、轻量、好用的 Bilibili 直播录制工具，纯 Go 实现，开箱即用。</p>

<p align="center">
  <a href="go.mod"><img src="https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go" alt="Go"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green" alt="License"></a>
  <img src="https://img.shields.io/badge/platform-Linux%20%7C%20macOS%20%7C%20Windows-blue" alt="Platform">
</p>

Suika 是一个轻量的 Bilibili 直播录制工具：运行单个可执行文件，扫码登录并添加房间后即可自动录制原画 FLV 与弹幕等事件。长直播会自动分段，下播后合并为完整视频；全程纯 Go 实现，不需要 ffmpeg 或额外依赖。

## 特性

- **简单轻量**：下载即用，单二进制运行，扫码登录后添加房间即可自动录制。
- **开播检测**：每个房间保持弹幕 WebSocket 长连接，断线重连并带轮询兜底。
- **原始录制**：纯 Go 拉流与解析 FLV，进程异常退出也不会损坏已写入的文件。
- **自动分段**：按时间与关键帧切分（默认 120 分钟/段），每段可独立播放。
- **会话合并**：直播结束后自动合并全部分段并拼接弹幕 JSONL。
- **弹幕留存**：按分段保存为 JSONL，包含弹幕、礼物、SuperChat、上舰等原始事件。
- **稳定运行**：断流重连、健康看门狗、崩溃安全的 `meta.json`、重启恢复未完成的合并。
- **风控处理**：WBI 签名、buvid 指纹、请求重试、旧接口回退与房间级冷却。
- **多端支持**：Web 面板、桌面应用（Wails v3），以及 HTTP / gRPC 接口。
- **磁盘保护**：剩余空间不足时自动停止录制，空间恢复后继续。

## 快速开始

### 桌面端

从 [Releases](https://github.com/xgbt/suika/releases) 下载对应平台的安装包：

- macOS 13+（`.dmg`，未签名，首次打开需在系统设置中允许）
- Windows（`.zip`，需要 WebView2 运行时）
- Linux（`.tar.gz` / `.deb`，需要 GTK4 与 WebKitGTK 6.0）

### 服务端

需要 Go 1.27+，无需 cgo 或外部二进制。

```bash
go run ./cmd/suika -conf ./configs    # HTTP :8000, gRPC :9000
```

再用 Web 面板或接口添加房间。登录凭据通过面板中的二维码登录获取，保存于 SQLite 并立即生效，无需重启。

```bash
cd web
npm install
npm run dev    # 默认代理 /v1 到 http://localhost:8000
```

### Docker

```bash
docker build -t suika .
docker run --rm -p 8000:8000 -p 9000:9000 \
  -v /path/to/configs:/data/conf \
  -v /path/to/db:/app/data \
  -v /path/to/recordings:/app/recordings \
  suika
```

挂载的配置文件需要监听 `0.0.0.0`，并将数据库和录制目录设为 `./data/suika.db` 与 `./recordings`。接口默认无鉴权，请勿暴露到公网。

## 配置

部署相关配置位于 [`configs/config.yaml`](configs/config.yaml)：

- `recorder.record_root`：录制目录，默认为系统视频目录下的 `Suika/`。
- `data.database.source`：SQLite 数据库路径，默认为用户配置目录下的 `Suika/suika.db`。

录制目录下按 `Suika/<房间>_<主播>/<日期>/` 保存视频与 `meta.json`。详细说明见 [`docs/design/bili-recorder.md`](docs/design/bili-recorder.md)。

## 开发

```bash
make init     # 安装 wire / buf
make all      # 生成 API、配置与依赖注入代码
make build    # 构建到 ./bin/
go test -mod=mod ./...
make desktop  # 打包当前平台的桌面应用到 ./bin/desktop/
```

目录结构与开发约定见 [`CLAUDE.md`](CLAUDE.md)，领域术语见 [`CONTEXT.md`](CONTEXT.md)，架构图见 [`docs/design/architecture-diagrams.md`](docs/design/architecture-diagrams.md)。

## 开源协议

本项目基于 [MIT License](LICENSE) 开源。

感谢 [Kratos](https://github.com/go-kratos/kratos)、[Wails](https://github.com/wailsapp/wails) 等开源项目。
