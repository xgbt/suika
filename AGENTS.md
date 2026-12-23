# Repository Guidelines

## Project Structure & Module Organization
Suika is a Go 1.27/Kratos v3 service for Bilibili room management and recording.

- `api/<domain>/v1/`: protobuf contracts, error reasons, and generated bindings.
- `cmd/suika/`: entrypoint and Wire assembly.
- `internal/{server,service,biz,data}/`: Kratos transport, DTO validation, domain rules, persistence, and provider adapters (`bili/`, `recorder/`).
- `web/`: React + Ant Design dashboard; source/assets live in `src/`.
- `docs/`: ADRs and design notes; `CONTEXT.md` is the domain glossary.

Place Go tests in `*_test.go` files beside implementations.

## Build, Test, and Development Commands
Run backend commands from the repository root; relative database and recording paths resolve there.

```bash
make init      # install generators
make api       # regenerate APIs/OpenAPI
make config    # regenerate config code
make all       # run generators, then tidy modules
make build     # write binaries to ./bin/
go run ./cmd/suika -conf ./configs
go test -mod=mod ./...
cd web && npm install && npm run dev    # proxy /v1 to :8000
cd web && npm run build && npm run lint
```

Use `-mod=mod` for direct Go commands. SQLite is pure Go (no cgo); no Go linter or coverage threshold exists.

## Coding Style & Naming Conventions
Use `gofmt` and standard Go naming. Keep Kratos layers separate: `service` handles DTOs, `biz` owns domain rules, `data` owns persistence/providers, and only `cmd` wires them. Name types `<Resource>Repo`, `<Resource>Usecase`, and `<Resource>Service`; conversions `to<Resource>PO`/`to<Resource>DO`; errors `Err<Resource><Cause>`.

Never hand-edit generated files (`*.pb.go`, `wire_gen.go`, `openapi.yaml`). Regenerate from source. Web code uses TypeScript, React function components, and ESLint.

## Testing Guidelines
Isolate layers: fake use cases in service tests, fake repositories in biz tests, and use real storage in data tests. Use `t.TempDir()` for SQLite/filesystems and an external package when importing server construction. Add focused regression tests for fixes and behavior changes.

## Commit & Pull Request Guidelines
Use Conventional Commits, e.g. `feat(room-list): ...`, `fix: ...`, `refactor: ...`, or `test: ...`. Commit generated artifacts with their sources. Pull requests should summarize behavior, link the issue/spec, list validation commands, and include UI screenshots when relevant.

## Configuration & Security Notes
Keep only deployment-varying settings in `configs/config.yaml`; behavioral tuning belongs in code constants. Bilibili credentials come from QR login and live in SQLite; `recorder.cookie` is ignored. Protect the database and do not expose this unauthenticated service publicly. Read `CLAUDE.md`, `CONTEXT.md`, `docs/adr/`, and `docs/design/` before architectural changes.
