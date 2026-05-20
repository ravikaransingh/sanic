# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project overview

Sanic is an async Python 3.10+ web server and web framework. It is also ASGI compliant. Performance is a primary design goal — the codebase makes use of `uvloop` and `ujson` by default (both can be disabled with `SANIC_NO_UVLOOP=1` / `SANIC_NO_UJSON=1`), and ships a custom multi-process worker manager rather than relying on an external WSGI/ASGI server.

## Common commands

Use `tox` for the canonical test/lint/type-check environments — the CI matrix in `.github/workflows/tests.yml` runs against tox envs.

```bash
# Install for development
pip install -e ".[dev]"

# Run the full test suite (parallel, matches CI)
tox -e py310           # single-threaded (py310 only; see tox.ini)
tox                    # full matrix (uses pytest -n 3 --dist loadgroup)

# Run a single test file or test
pytest tests/test_app.py
pytest tests/test_app.py::test_app_name
pytest tests/test_app.py -k "keyword"

# Run with no C-extension deps (mirrors `*-no-ext` CI envs)
SANIC_NO_UJSON=1 SANIC_NO_UVLOOP=1 pytest tests/...

# Lint, format, type-check, security (each maps to a tox env)
tox -e lint            # ruff check + ruff format --check + slotscheck
tox -e type-checking   # mypy sanic
tox -e security        # bandit against bandit.baseline
make fix               # ruff check --fix
make format            # ruff format
make pretty            # format + fix

# Coverage
tox -e coverage
```

`tox -e lint` runs `slotscheck -m sanic` in addition to ruff — Sanic relies on `__slots__` widely, so new classes in `sanic/` are expected to declare them (or be intentionally excluded).

Line length is **79** (enforced by ruff). Ruff config is in `pyproject.toml`; `sanic` is the only first-party import group.

## Architecture

### Entry points and app lifecycle

- `sanic.app.Sanic` (`sanic/app.py`, ~2500 lines) is the central class. It composes many mixins (`mixins/routes.py`, `mixins/listeners.py`, `mixins/middleware.py`, `mixins/signals.py`, `mixins/static.py`, `mixins/startup.py`, `mixins/commands.py`, `mixins/exceptions.py`) on top of `base.root.BaseSanic`. When adding a new app-level capability, the convention is to add it to the matching mixin rather than `app.py` directly.
- `Sanic.__init__` wires together a `Router` (`sanic/router.py`, wrapping `sanic_routing`), a `SignalRouter` (`sanic/signals.py`), an `ErrorHandler` (`sanic/handlers/`), and a `Config` (`sanic/config.py`, env-driven via the `SANIC_` prefix).
- `Blueprint` (`sanic/blueprints.py`) and `BlueprintGroup` (`sanic/blueprint_group.py`) defer route/middleware/listener registration until `app.blueprint(bp)` copies them onto the app.

### Request → Response flow

1. The worker process opens a socket and instantiates `HttpProtocol` (`sanic/server/protocols/http_protocol.py`) — an `asyncio.Protocol` subclass. WebSockets use `WebSocketProtocol` from the same directory.
2. `HttpProtocol` drives an `Http` state machine in `sanic/http/http1.py` (or `http3.py` when HTTP/3 is enabled via the `http3` extra). Stages are defined in `sanic/http/constants.py` (`Stage.IDLE → REQUEST → HANDLER → RESPONSE → IDLE`).
3. The HTTP layer constructs a `Request` (`sanic/request/`), runs request middleware, dispatches via the router to the handler, then runs response middleware. Signals (`sanic/signals.py`) are fired at well-known events throughout (see `Event` enum).
4. Responses are produced via helpers in `sanic/response/` (`json`, `text`, `html`, `file`, `redirect`, `empty`, `raw`, `ResponseStream`). `BaseHTTPResponse` is the underlying type.

### Multi-process worker model

Sanic's default runtime is **not** a single process. `sanic/worker/manager.py` (`WorkerManager`) spawns worker processes via `multiprocessing`, each running `worker_serve` from `sanic/worker/serve.py`. Related pieces:

- `sanic/worker/process.py` — per-process state machine (`ProcessState`, `WorkerProcess`, `Worker`).
- `sanic/worker/multiplexer.py` — `WorkerMultiplexer` (`app.m`) exposes cross-process control (restart, scale, terminate) from inside a worker.
- `sanic/worker/reloader.py`, `restarter.py` — file-watch dev reloads and graceful restarts.
- `sanic/worker/inspector.py` + `sanic/cli/inspector*.py` — out-of-band inspector server, controlled by the `sanic inspect` CLI.
- `sanic/worker/loader.py` — `AppLoader` / `CertLoader` re-import the app and TLS certs inside each worker (workers do not share the parent's imported state).

The implication for code changes: anything that needs to survive across workers must be reloadable from the app factory or shared via `SharedContext` (`sanic/types/shared_ctx.py`) / the multiplexer's IPC. Holding global mutable state in module scope will not work across workers.

### Startup, ASGI, and TouchUp

- `sanic/mixins/startup.py` contains `StartupMixin` — `app.run()`, `app.prepare()`, `Sanic.serve()` live here. This is where the worker manager is constructed and where the single-process vs multi-process branch is decided.
- `sanic/asgi.py` (`ASGIApp`, `Lifespan`) is the ASGI adapter used when Sanic is run under an external ASGI server (e.g., `uvicorn sanic_app:app`). It bypasses `HttpProtocol` entirely.
- `sanic/touchup/` is a small AST-rewriting layer. `TouchUp.run(app)` is invoked during startup and rewrites methods registered via `@TouchUp.register` / `TouchUpMeta` (used in `app.py` and `http/http1.py`) to specialize them based on app config (e.g., remove `if app.debug` branches when not in debug). When editing methods on classes that use `TouchUpMeta` or are listed in the registry, be aware that the runtime version may differ from the source — `app.test_mode` preserves the original under `_<method_name>`.

### CLI

`sanic/__main__.py` → `sanic/cli/app.py` (`SanicCLI`). The `sanic` console script (declared in `setup.py`) is the production entrypoint; `sanic inspect ...` and `sanic <module>:app` are the two most common invocations. The CLI parses arguments in `sanic/cli/arguments.py` and dispatches into `StartupMixin.serve`.

## Documentation sources

- `docs/` — Sphinx API docs (`make docs`, `tox -e docs` runs `make docs-test`).
- `guide/` — the user guide site (a Sanic app itself; `make guide-serve`). Content is in `guide/content/`.
- Public user guide: https://sanic.dev/

## Release / changelog

- Changelog fragments live in `changelogs/` (towncrier-style). `make changelog` runs `scripts/changelog.py`. `make release version=X.Y` runs `scripts/release.py`.
- Version is read from `sanic/__version__.py` by `setup.py` at install time.
