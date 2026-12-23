# Suika

A Bilibili live-stream recording service built on
[Kratos](https://github.com/go-kratos/kratos) (go-kratos/v3). Suika
monitors a set of live rooms and, the moment a streamer goes live,
records the original-quality FLV stream plus every danmaku event to
disk, splits long streams into segments, and merges each finished
session's segments into a single FLV file (pure Go, no external tools).
Rooms are managed through a CRUD API and a web dashboard.

Automated cutting and publishing workflows are not implemented.

## Features

- **Live detection**: resident danmaku WebSocket per room (reconnect +
  room-state re-probe built in), with a jittered polling fallback.
- **Recording**: FLV pulled and parsed in pure Go — no external tools
  involved at all, so files stay valid even if the process dies.
- **Segmentation**: time-based splits on video keyframes (default
  120 min/part); every part gets the stream headers re-injected and is
  independently playable.
- **Danmaku**: per-part JSONL covering danmaku, gifts, SuperChat,
  guard purchases, and entry effects (raw payload kept).
- **Resilience**: auto-reconnect on stream drops (separate
  CDN-transient budget), health watchdog, crash-safe `meta.json`,
  startup recovery for interrupted merges.
- **Session merge**: at session end, all segment FLVs are merged into a
  single file and the danmaku JSONL files concatenated — pure Go, no
  ffmpeg (default on; set `merge_enabled: false` to keep the parts).
- **Room management**: sqlite-backed room CRUD API (HTTP + gRPC) and a
  React + Ant Design dashboard.
- **Risk-control handling**: WBI signing, buvid fingerprints, one-shot
  refresh-and-retry, legacy API fallback, per-room cooldown ladder.

## Requirements

- Go 1.27+. The sqlite driver is pure Go, so the server build needs no cgo.
- No external binaries: recording and the session merge are pure Go.
- Node.js only if you want to run the web dashboard.

## Quick start

Run the backend from the project root, including when debugging. The default
config directory is `./configs`; database and recording paths are relative
to the working directory, not to the config directory. Running from
`cmd/suika/` would create a separate database and recording directory.

```bash
make init        # once: installs wire + buf

go run ./cmd/suika                    # HTTP :8000, gRPC :9000
```

The Bilibili login cookie is not a config item — open the web dashboard
(`web/`, see below) and scan the QR code in the header's account bar.
The credential is persisted in the sqlite `credentials` table and
hot-swapped into the recorder without a restart (source quality requires
a logged-in account).

Add a room to monitor (the recorder picks it up immediately, no restart):

```bash
curl -X POST localhost:8000/v1/rooms/create \
     -d '{"room":{"room_id":123456,"record_enabled":true}}'
```

Recordings land under `Suika/<room_id>_<streamer>/<date>/` in the system videos
directory (`~/Movies` on macOS), and the database in `Suika/suika.db` under the
user config directory. Set `recorder.record_root` / `data.database.source` to
override. Each session's `meta.json` is the history source of truth.

The API has no authentication, so it listens on `127.0.0.1` by default.

## API

`RoomService`'s five RPCs are exposed on both HTTP and gRPC; HTTP routes
are all `POST` with a JSON body:

| RPC | HTTP route | Purpose |
|---|---|---|
| CreateRoom | `POST /v1/rooms/create` | Register a room by its platform `room_id` |
| ListRooms | `POST /v1/rooms/list` | Paginated list; optional exact-match filters (`room_id` / `streamer_name` / `room_title` / `record_enabled`) |
| GetRoom | `POST /v1/rooms/get` | One room plus its live runtime state |
| UpdateRoom | `POST /v1/rooms/update` | Toggle `record_enabled` via `update_mask` |
| DeleteRoom | `POST /v1/rooms/delete` | Delete a room |

`CreateRoom` only requires `room_id` and `record_enabled`. The streamer name
and room title are output-only and are filled from Bilibili room information;
the runtime fields (`live_status`, `record_status`, write progress, the
granted stream quality `granted_qn` / `granted_qn_desc`, …) are output-only
as well. `UpdateRoom` only toggles `record_enabled` via `update_mask`.

`AccountService` manages the Bilibili account the recorder acts as
(`api/account/v1/account.proto`, also HTTP + gRPC):

| RPC | HTTP route | Purpose |
|---|---|---|
| CreateQRLogin | `POST /v1/account/qr-login/create` | Generate a QR login session (~180s expiry) |
| PollQRLogin | `POST /v1/account/qr-login/poll` | Poll scan status; on confirm, persist the cookie and hot-swap it |
| GetAccountStatus | `POST /v1/account/status/get` | Report the logged-in account (verified against Bilibili) |
| Logout | `POST /v1/account/logout` | Local logout: delete the stored credential |

`SessionService` manages finished recordings (`api/session/v1/session.proto`,
also HTTP + gRPC):

| RPC | HTTP route | Purpose |
|---|---|---|
| ListSessions | `POST /v1/sessions/list` | Sessions, newest first; optional `room_id` / `status` filters |
| GetSession | `POST /v1/sessions/get` | Status, files, size, duration, quality, path, errors |
| DeleteSession | `POST /v1/sessions/delete` | Delete a session's files |
| RetryMerge | `POST /v1/sessions/merge` | Retry a partially merged session in the background (not while the room is live) |
| RevealSessionFile | `POST /v1/sessions/reveal` | Show a file in the file manager (empty `id`: open the recording folder) |
| OpenSessionFile | `POST /v1/sessions/open` | Open a file with the default app |

Reveal and open act on the machine running the backend. The web dashboard can
also preview FLV (`GET /v1/sessions/file?id=&name=`); seeking is limited to
the buffered range because recordings carry no keyframe index.

The generated `openapi.yaml` at the repo root is regenerated by `make api`.

## Configuration

`-conf` points at a directory; every yaml inside is merged into one
config (the repo ships only `config.yaml`). Key settings live under
`recorder:` — `record_root` and
`merge_enabled` (merge segments into one file per session at session
end, default true). The deprecated `cookie` field is ignored — the
credential comes from web QR login (sqlite `credentials` table).
Behavioral tuning (segment length, reconnect policy, poll interval,
stream quality) is code constants, not config fields. See
`docs/design/bili-recorder.md` §7 for the full list and defaults.

## Development

```bash
make api       # regenerate api/ proto stubs + openapi.yaml
make config    # regenerate internal/conf from conf.proto
make all       # api + config + wire + go mod tidy
make build     # build all packages into ./bin/

go test -mod=mod ./...     # all tests (sqlite via t.TempDir())
```

### Web dashboard

```bash
cd web
npm install
npm run dev    # vite dev server, proxies /v1 -> http://localhost:8000
```


## Desktop app

The desktop build (Wails v3, `-tags desktop,production`) runs the backend on a
random loopback port and shows the dashboard in a native window. Closing the
window keeps recording in the background; quit from the tray menu (on Linux
without a tray host, closing the window quits).

```bash
make desktop                              # package for this machine -> bin/desktop/
bash build/package.sh darwin amd64 arm64  # both macOS architectures, on a Mac
bash build/package.sh windows amd64 arm64 # Windows cross-compiles from any host
```

macOS and Linux need cgo and must be built on that OS; Linux only for its own
architecture (`libgtk-4-dev libwebkitgtk-6.0-dev libx11-dev`).
`.github/workflows/desktop.yml` builds Linux and Windows; macOS is built locally.
On a `v*` tag, push the tag and run `make release-macos` on a Mac to build both
macOS architectures and upload them to that GitHub Release alongside the Linux
and Windows artifacts.

Requirements on the user's machine: macOS 13+; Windows with the WebView2
runtime; Ubuntu 24.04+ / Debian 13+ or equivalent. The packages are not signed
with a developer certificate, so macOS and Windows warn on first launch.

Settings, database and `suika.log` live in `Suika/` under the user config
directory. An optional `config.yaml` there can set `recorder.record_root` and
`data.database.source`.

## Docker

```bash
docker build -t suika .
docker run --rm \
  -p 8000:8000 -p 9000:9000 \
  -v /path/to/configs:/data/conf \
  -v /path/to/db:/app/data \
  -v /path/to/recordings:/app/recordings \
  suika
```

The image needs no external tools — recording and merging are pure Go.
Mount your config directory at `/data/conf` (it must contain
`config.yaml`). That config must listen on `0.0.0.0` and set
`data.database.source: ./data/suika.db` and
`recorder.record_root: ./recordings` so data lands in the mounted volumes. The
API has no authentication: publish the ports only to trusted networks.

## Documentation

- [`docs/design/bili-recorder.md`](docs/design/bili-recorder.md) —
  deep-dive technical doc (Chinese): runtime model, core flows, risk
  control, on-disk layout, config, failure handling.
- [`docs/design/architecture-diagrams.md`](docs/design/architecture-diagrams.md) —
  architecture diagrams: system/app architecture, sequence diagrams,
  state machines, ER view.
- [`CLAUDE.md`](CLAUDE.md) — repo conventions: layering, naming,
  build commands, the add-a-resource checklist.
- [`CONTEXT.md`](CONTEXT.md) — domain glossary.

## Project layout

```text
api/room/v1/          RoomService proto (DTO) + generated bindings
api/account/v1/       AccountService proto (DTO) + generated bindings
cmd/suika/            Entrypoint + Wire wiring
configs/              Deployment config only; credentials live in SQLite
docs/adr/             Architectural decisions
docs/design/          Technical design docs
internal/server/      HTTP / gRPC servers + recorder Daemon
internal/service/     DTO <-> DO conversion, request validation
internal/biz/         Domain objects, usecases, repo/client interfaces
internal/data/        sqlite repos + thin Wire constructors
internal/data/bili/   Bilibili API client + danmaku WS
internal/data/recorder/  FLV recording pump + session merge
web/                  React + Ant Design dashboard
openapi.yaml          Generated OpenAPI document
```
