import argparse
import asyncio
import json
import sys
from fastapi import FastAPI, HTTPException
from fastapi.openapi.docs import get_redoc_html, get_swagger_ui_html
from starlette.datastructures import Headers
from starlette.responses import FileResponse
from starlette.staticfiles import NotModifiedResponse
from fastapi.staticfiles import StaticFiles
import uvicorn
import os
import time
import logging
import traceback
from fastapi.middleware.cors import CORSMiddleware
import pathlib
import threading
import queue
import signal

from nonoha_core import environment
from nonoha_core.node_registry import NodeRegistry
import nonoha_core.nodes
import sci_nodes

import nonoha_engine.node_flow.router
import nonoha_engine.node_flow.node_flow
from nonoha_engine.node_flow.nodes import (
    clock_nodes,
    data_nodes,
    flow_nodes,
    graph_nodes,
    record_nodes,
    process_nodes,
)

# import nonoha_engine.webrtc_gateway.router

from nonoha_core.inspection import PROTOCOL_VERSION as INSPECTOR_PROTOCOL_VERSION

from .node_flow.inspector_ws import InspectorHost
from . import env_file
from .access import Access, AccessError, Level, editing_list, resolve_list_path
from .env_settings import EnvSettings
from .engine_url import ENGINE_URL_NAME, engine_url, parse_external_url, set_in_process
from .node_flow.catalog import catalog as build_catalog
from .node_flow.graph_files import GraphCipher, encrypt_flow
from .plugin_management.plugin_host import PluginHost
from .request_guard import RequestGuard, is_loopback_bind, is_public_name
from .runtime_config import RuntimeConfig


__version__ = "1.3.0.dev1"

logger = logging.getLogger(__name__)


def _set_process_priority():
    """Set process priority and scheduling parameters for optimal real-time performance."""
    if sys.platform == "win32":
        _set_process_priority_windows()
    # macOS/Linux: currently no action needed


def _set_process_priority_windows():
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.windll.kernel32
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    handle = kernel32.GetCurrentProcess()

    # --- Process priority ---
    kernel32.SetPriorityClass.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel32.SetPriorityClass.restype = wintypes.BOOL
    ABOVE_NORMAL_PRIORITY_CLASS = 0x00008000
    if kernel32.SetPriorityClass(handle, ABOVE_NORMAL_PRIORITY_CLASS):
        logger.info("Process priority set to ABOVE_NORMAL_PRIORITY_CLASS")
    else:
        logger.warning(
            f"Failed to set process priority: error {ctypes.GetLastError()}"
        )

    # --- Disable CPU execution speed throttling (Windows 11+) ---
    # Windows 11 applies EcoQoS (CPU frequency reduction / E-core scheduling)
    # to processes without visible windows. When the engine is launched with
    # CREATE_NO_WINDOW (no console window), this throttling degrades asyncio event loop responsiveness and WebSocket
    # throughput. Explicitly opting out ensures consistent CPU performance.
    class PROCESS_POWER_THROTTLING_STATE(ctypes.Structure):
        _fields_ = [
            ("Version", wintypes.ULONG),
            ("ControlMask", wintypes.ULONG),
            ("StateMask", wintypes.ULONG),
        ]

    state = PROCESS_POWER_THROTTLING_STATE()
    state.Version = 1  # PROCESS_POWER_THROTTLING_CURRENT_VERSION
    state.ControlMask = 0x1  # PROCESS_POWER_THROTTLING_EXECUTION_SPEED
    state.StateMask = 0  # 0 = disable throttling

    kernel32.SetProcessInformation.argtypes = [
        wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
    ]
    kernel32.SetProcessInformation.restype = wintypes.BOOL

    if kernel32.SetProcessInformation(
        handle,
        4,  # ProcessPowerThrottling
        ctypes.byref(state),
        ctypes.sizeof(state),
    ):
        logger.info("CPU execution speed throttling disabled")
    else:
        logger.warning(
            f"Failed to disable CPU throttling: error {ctypes.GetLastError()}"
        )


class EditorStaticFiles(StaticFiles):
    """StaticFiles with Cache-Control headers for Next.js static export."""

    def file_response(self, full_path, stat_result, scope, status_code=200):
        request_headers = Headers(scope=scope)
        response = FileResponse(full_path, status_code=status_code, stat_result=stat_result)

        # Cache-ControlをETag比較前に設定 → NotModifiedResponseにも引き継がれる
        path_str = str(full_path)
        if "/_next/static/" in path_str or "\\_next\\static\\" in path_str:
            response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
        else:
            response.headers["Cache-Control"] = "no-cache"

        if self.is_not_modified(response.headers, request_headers):
            return NotModifiedResponse(response.headers)
        return response


class AppStaticFiles(StaticFiles):
    """StaticFiles with no-cache for VNF workspace app files."""

    def file_response(self, full_path, stat_result, scope, status_code=200):
        request_headers = Headers(scope=scope)
        response = FileResponse(full_path, status_code=status_code, stat_result=stat_result)
        response.headers["Cache-Control"] = "no-cache"

        if self.is_not_modified(response.headers, request_headers):
            return NotModifiedResponse(response.headers)
        return response


_STATIC_MEDIA_TYPES = {
    ".js": "text/javascript",
    ".mjs": "text/javascript",
    ".json": "application/json",
    ".css": "text/css",
    ".svg": "image/svg+xml",
    ".wasm": "application/wasm",
}


class PluginStaticFiles(StaticFiles):
    """A plugin's static folder, served as-is (the engine never reads it).

    Media types are fixed for script-like files: on Windows the registry can
    map .js to text/plain, which browsers refuse for ES modules.
    """

    def file_response(self, full_path, stat_result, scope, status_code=200):
        request_headers = Headers(scope=scope)
        media_type = _STATIC_MEDIA_TYPES.get(pathlib.Path(str(full_path)).suffix.lower())
        response = FileResponse(
            full_path, status_code=status_code, stat_result=stat_result, media_type=media_type
        )
        response.headers["Cache-Control"] = "no-cache"
        response.headers["X-Content-Type-Options"] = "nosniff"

        if self.is_not_modified(response.headers, request_headers):
            return NotModifiedResponse(response.headers)
        return response


def _static_rev(static_dir: pathlib.Path) -> str:
    """A cheap revision of a static folder, for cache-busting module URLs."""
    newest = 0.0
    for path in static_dir.rglob("*"):
        try:
            newest = max(newest, path.stat().st_mtime)
        except OSError:
            continue
    return str(int(newest))


def _engine_root(runtime_config: RuntimeConfig) -> pathlib.Path:
    """The folder whose flows/, editor_html/ and plugins/ the engine uses
    by default: ``RuntimeConfig.app_dir`` when the launcher states it, else
    the folder of the program that was started."""
    if runtime_config.app_dir:
        return pathlib.Path(runtime_config.app_dir).resolve()
    return pathlib.Path(sys.argv[0]).resolve().parent


def _plugins_path(args, runtime_config: RuntimeConfig) -> pathlib.Path | None:
    """``--plugins``, else ``<engine root>/plugins`` (read only when it holds
    a manifest.json); None when the program loads only its own plugins
    (``RuntimeConfig.external_plugins``), and then ``--plugins`` is refused."""
    if not runtime_config.external_plugins:
        if args.plugins_path:
            raise SystemExit("--plugins: this program loads only the plugins it was built with")
        return None
    return pathlib.Path(args.plugins_path) if args.plugins_path else _engine_root(runtime_config) / "plugins"


def _register_all_nodes(
    node_registry: NodeRegistry,
    plugin_host: PluginHost,
    runtime_config: RuntimeConfig,
    plugins_path: pathlib.Path | None = None,
):
    """Register all nodes: core, engine, builtin plugins, dynamic plugins."""
    # === Core Nodes ===
    nonoha_core.nodes.register_nodes(node_registry)

    # === Engine Nodes ===
    node_registry.register_node("HiResClock", clock_nodes.HiResClockNode)

    # scipy filter/resample nodes come from the shared sci-nodes package
    # (packages/sci-nodes submodule), also used by nonoha-embedded.
    sci_nodes.register_nodes(node_registry)

    node_registry.register_node("PortValuesSend", graph_nodes.PortValuesSendNode)
    node_registry.register_node("GraphControl", flow_nodes.GraphControlNode)

    node_registry.register_node("DataFileWrite", data_nodes.DataFileWriteNode)
    node_registry.register_node("DataFileRead", data_nodes.DataFileReadNode)

    node_registry.register_node("Record", record_nodes.RecordNode)
    node_registry.register_node("Replay", record_nodes.ReplayNode)
    node_registry.register_node("RotatingRecord", record_nodes.RotatingRecordNode)

    node_registry.register_node("Process", process_nodes.ProcessNode)

    # === Plugins ===
    if runtime_config.builtin_plugins:
        plugin_host.load_builtin_plugins(runtime_config.builtin_plugins, node_registry)

    if plugins_path is not None:
        plugin_host.load_plugins(plugins_path, node_registry)


async def _generate_app(
    node_registry: NodeRegistry,
    node_flow_instance: nonoha_engine.node_flow.node_flow.NodeFlow,
    engine_root_path: pathlib.Path,
    vnf_file_path: pathlib.Path,
    plugin_host: PluginHost,
    runtime_config: RuntimeConfig,
    plugins_path: pathlib.Path | None = None,
    editor_html_path: pathlib.Path | None = None,
    inspector_enabled: bool = True,
    allow_origins: tuple[str, ...] | None = None,
    allow_hosts: tuple[str, ...] | None = None,
    env_settings: EnvSettings | None = None,
    lan_origins: bool = True,
    continue_on_graph_error: bool = False,
    access: Access | None = None,
) -> tuple[FastAPI, bool, bool]:  # Returns app, has_editor_html, has_app_html

    _register_all_nodes(node_registry, plugin_host, runtime_config, plugins_path)

    await node_flow_instance.load_node_flow_from_path(vnf_file_path, continue_on_graph_error)

    if access is None:
        access = Access(None)
    # The API's pages load their script from a CDN, on the engine's origin: where the
    # engine's pages keep tokens. Shown only while every client may do everything.
    app = FastAPI(docs_url=None, redoc_url=None)

    @app.get("/docs", include_in_schema=False)
    async def get_docs():
        if access.anonymous_level is not Level.FULL:
            raise HTTPException(status_code=404, detail="Not Found")
        return get_swagger_ui_html(openapi_url="/openapi.json", title="nonoha engine")

    @app.get("/redoc", include_in_schema=False)
    async def get_redoc():
        if access.anonymous_level is not Level.FULL:
            raise HTTPException(status_code=404, detail="Not Found")
        return get_redoc_html(openapi_url="/openapi.json", title="nonoha engine")

    @app.get("/")
    async def get_root():
        return {
            "node_flow_url": "/node-flow",
        }

    plugins = []
    for info in plugin_host.plugin_infos():
        static_dir = info["static_dir"]
        plugins.append({
            "id": info["id"],
            "name": info["name"],
            "builtin": info["builtin"],
            "version": info["version"],
            "static": f"/plugins/{info['id']}/static/" if static_dir is not None else None,
            "rev": _static_rev(static_dir) if static_dir is not None else None,
        })

    inspector_host = InspectorHost(
        node_flow_instance,
        inspector_enabled,
        plugins=[{"id": p["id"], "name": p["name"], "version": p["version"]} for p in plugins],
    )
    capabilities = {
        "engine": __version__,
        "inspector": {"enabled": inspector_enabled, "protocol": INSPECTOR_PROTOCOL_VERSION},
        "plugin_static": True,
        "env_settings": env_settings is not None,
        # Graphs can be started, stopped and given a definition while the engine runs
        "graph_control": True,
    }

    app.include_router(
        nonoha_engine.node_flow.router.generate_router(
            node_flow_instance,
            inspector_host=inspector_host,
            capabilities=capabilities,
            plugins=plugins,
            env_settings=env_settings,
            access=access,
        )
    )

    for info in plugin_host.plugin_infos():
        if info["static_dir"] is not None:
            app.mount(
                f"/plugins/{info['id']}/static",
                PluginStaticFiles(directory=info["static_dir"]),
                name=f"plugin-static-{info['id']}",
            )

    # app.include_router(nonoha_engine.webrtc_gateway.router.generate_router())

    has_editor_html = editor_html_path is not None and editor_html_path.exists()
    if has_editor_html:
        app.mount(
            "/editor",
            EditorStaticFiles(directory=editor_html_path, html=True),
            name="editor",
        )

    app_html_path = vnf_file_path / "app"
    has_app_html = app_html_path.exists()
    if has_app_html:
        app.mount(
            "/app",
            AppStaticFiles(directory=app_html_path, html=True),
            name="app",
        )

    # Cross-origin callers (the dev editor on another port, another engine's
    # editor) need CORS headers. No cookies or other credentials are used, so
    # "*" without credentials is enough; RequestGuard, added last and thus
    # outermost, has already turned away origins that are not allowed.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(
        RequestGuard,
        allow_origins=allow_origins if allow_origins is not None else runtime_config.allow_origins,
        allow_hosts=allow_hosts if allow_hosts is not None else runtime_config.allow_hosts,
        lan_origins=lan_origins,
    )

    return app, has_editor_html, has_app_html


def command_encrypt_graphs(args):
    """Encrypt every graph file of a flow folder in place with the key read from stdin."""
    key = sys.stdin.readline().strip()
    try:
        cipher = GraphCipher(key)
    except ValueError:
        raise SystemExit("encrypt-graphs: stdin must hold the flow's key (GraphCipher.new_key())") from None
    written = encrypt_flow(pathlib.Path(args.vnf_file_path), cipher)
    print(f"Encrypted {len(written)} files in {args.vnf_file_path}", file=sys.stderr)


def command_access(runtime_config: RuntimeConfig, args):
    """The ``access`` subcommand: change the token list while no engine runs with it."""
    path = resolve_list_path(args.access_file or runtime_config.access_file, runtime_config.app_id)
    if path is None:
        raise SystemExit("access: this engine has no token list (give --access-file)")
    try:
        with editing_list(path) as token_list:
            match args.access_command:
                case "issue":
                    level = Level.parse(args.level)
                    if level is Level.FULL and runtime_config.full_tokens:
                        raise SystemExit("access: this program takes the full tokens it was built with only")
                    record, token = token_list.issue(args.name, level)
                    print(json.dumps({**record.public(), "token": token}) if args.json else token)
                case "list":
                    tokens = [t.public() for t in token_list.tokens]
                    print(json.dumps(tokens) if args.json else "\n".join(f"{t['id']}  {t['level']:4}  {t['name']}" for t in tokens))
                case "revoke":
                    if token_list.revoke(args.token_id) is None:
                        raise SystemExit(f"access: no token {args.token_id}")
                case "anonymous":
                    token_list.anonymous_level = Level.parse(args.level)
    except AccessError as e:
        raise SystemExit(f"access: {e.message}") from None
    except ValueError as e:
        raise SystemExit(f"access: {e}") from None


async def command_catalog(runtime_config: RuntimeConfig, args):
    """Write the node catalog as JSON to a file."""
    node_registry = NodeRegistry()
    plugin_host = PluginHost()

    _register_all_nodes(node_registry, plugin_host, runtime_config, _plugins_path(args, runtime_config))

    # Same shape as GET /node-flow/catalog/nodes
    catalog = build_catalog(node_registry)

    output_path = pathlib.Path(args.output)
    output_path.write_text(json.dumps(catalog, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"Catalog written to {output_path} ({len(catalog)} nodes)", file=sys.stderr
    )

    # Finalize plugins to ensure proper C++ extension cleanup
    await plugin_host.finalize()


def _warn_exposure(bind_host: str, allow_hosts: tuple[str, ...], anonymous_level: Level) -> None:
    """Say plainly what a client without a token can do when the engine can be reached from elsewhere.

    Behavior is unchanged; this only makes the exposure visible.
    """
    if anonymous_level is Level.NONE:
        return
    can = (
        "edit graphs and run code on this machine"
        if anonymous_level is Level.FULL
        else "use the visible graphs (their inputs, properties, data files and environment values)"
    )
    if bind_host not in ("127.0.0.1", "localhost", "::1"):
        logging.warning(f"Listening on {bind_host}: anyone on the same network can {can} without a token.")
    public = [h for h in allow_hosts if is_public_name(h)]
    if public:
        logging.warning(
            f"Allowed public host names ({', '.join(public)}): through a public tunnel, "
            f"anyone who knows the URL can {can} without a token."
        )


def stdin_monitor(command_queue: queue.Queue, shutdown_event: threading.Event):
    """Monitor stdin for commands in a separate thread"""
    logging.info("Starting stdin monitor thread")
    while not shutdown_event.is_set():
        try:
            line = sys.stdin.readline()
            if not line:  # EOF (stdin closed or /dev/null)
                break
            command = line.strip()
            logging.info(f"Stdin command received: {command}")
            if command == "quit":
                logging.info("Shutdown command received from stdin")
                command_queue.put("shutdown")
                break
        except Exception as e:
            logging.error(f"Error reading stdin: {e}")
            break
    logging.info("Stdin monitor thread exiting")


async def main(runtime_config: RuntimeConfig):
    # Set up signal handler to convert SIGINT to graceful shutdown
    shutdown_event_signal = asyncio.Event()

    def signal_handler(signum, frame):
        logging.info(f"Signal {signum} received, initiating graceful shutdown...")
        shutdown_event_signal.set()

    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)  # CTRL+C
    if sys.platform == "win32":
        signal.signal(signal.SIGBREAK, signal_handler)  # CTRL+BREAK on Windows
    else:
        signal.signal(signal.SIGTERM, signal_handler)  # systemd stop etc.

    # Parse arguments first to get log level
    parser = argparse.ArgumentParser(
        description=f"nonoha engine v{__version__}",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "--version",
        action="version",
        version=f"nonoha-engine {__version__}",
        help="Show version information",
    )

    parser.add_argument(
        "--host",
        type=str,
        default=runtime_config.default_host,
        help="Bind socket to this host (0.0.0.0 for external access, 127.0.0.1 for local only)",
    )

    parser.add_argument(
        "--port",
        type=int,
        default=runtime_config.default_port,
        help="Port number to listen for connections",
    )

    parser.add_argument(
        "--vnf",
        type=str,
        default=None,
        help="VNF file path",
        dest="vnf_file_path",
    )

    parser.add_argument(
        "--plugins",
        type=str,
        default=None,
        help="Path to the plugins directory",
        dest="plugins_path",
    )

    parser.add_argument(
        "--editor-html",
        type=str,
        default=None,
        help="Path to the editor_html directory (overrides auto-detection from engine root)",
        dest="editor_html_path",
    )

    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        help="Set the logging level",
        dest="log_level",
    )

    parser.add_argument(
        "--debug-save-log",
        action="store_true",
        help="Save logs to file automatically for debugging (logs/nonoha_engine_YYYYMMDD_HHMMSS_PID.log)",
        dest="debug_save_log",
    )

    parser.add_argument(
        "--readonly",
        action="store_true",
        help="Read-only mode: changes are not persisted to disk",
    )

    parser.add_argument(
        "--on-graph-error",
        choices=["stop", "continue"],
        default="stop",
        dest="on_graph_error",
        help="When a graph of the startup list cannot be loaded: 'stop' ends the start, "
        "'continue' starts the engine without that graph (GET /node-flow/flow says why it is missing)",
    )

    parser.add_argument(
        "--inspector",
        choices=["on", "off"],
        default=None,
        help="Inspector WebSocket endpoint for live port sampling (default: on unless the build turned it off)",
    )

    parser.add_argument(
        "--allow-host",
        action="append",
        default=[],
        metavar="NAME",
        help="Accept this Host name (tunnels, VPN or company DNS names; a leading dot also allows subdomains, e.g. .ngrok-free.app). Repeatable",
        dest="allow_hosts",
    )

    parser.add_argument(
        "--allow-origin",
        action="append",
        default=[],
        metavar="ORIGIN",
        help="Accept requests from pages at this origin (e.g. https://dash.example.com). Repeatable",
        dest="allow_origins",
    )

    parser.add_argument(
        "--env-file",
        type=str,
        default=None,
        metavar="PATH",
        help="The .env file with this deployment's environment values (default: the per-user folder of RuntimeConfig.app_id, else none)",
        dest="env_file",
    )

    parser.add_argument(
        "--external-url",
        type=str,
        default=None,
        metavar="URL",
        help="The address people open this engine at from elsewhere (e.g. https://engine.example.com), given to nodes as NONOHA_ENGINE_URL (default: this machine's address)",
        dest="external_url",
    )

    parser.add_argument(
        "--anonymous-level",
        choices=("none", "use", "full"),
        default=None,
        help="What a client without a token may do (never more than the program allows; default: what it allows)",
        dest="anonymous_level",
    )

    parser.add_argument(
        "--access-file",
        type=str,
        default=None,
        metavar="PATH",
        help="The token list (default: the per-user folder of RuntimeConfig.app_id, else none)",
        dest="access_file",
    )

    subparsers = parser.add_subparsers(dest="subparser")

    access_parser = subparsers.add_parser(
        "access",
        help="Change the token list while no engine runs with it (a running engine: its API)",
    )
    access_commands = access_parser.add_subparsers(dest="access_command", required=True)
    issue_parser = access_commands.add_parser("issue", help="Issue a token; its value is shown this once")
    issue_parser.add_argument("name")
    issue_parser.add_argument("--level", choices=("use", "full"), required=True)
    issue_parser.add_argument("--json", action="store_true")
    list_parser = access_commands.add_parser("list", help="The tokens (never their values)")
    list_parser.add_argument("--json", action="store_true")
    revoke_parser = access_commands.add_parser("revoke", help="Revoke a token by its id")
    revoke_parser.add_argument("token_id")
    anonymous_parser = access_commands.add_parser("anonymous", help="What a client without a token may do")
    anonymous_parser.add_argument("level", choices=("none", "use", "full"))

    encrypt_parser = subparsers.add_parser(
        "encrypt-graphs",
        help="Encrypt every graph file of a flow folder in place (the key is read from stdin)",
    )
    encrypt_parser.add_argument("vnf_file_path", metavar="VNF", help="The flow folder (.vnf)")

    catalog_parser = subparsers.add_parser(
        "catalog",
        help="Write node catalog as JSON to a file",
    )
    catalog_parser.add_argument(
        "-o",
        "--output",
        required=True,
        help="Output file path for JSON catalog",
    )

    args = parser.parse_args()

    # === Subcommand early dispatch (before server initialization) ===
    if args.subparser == "catalog":
        await command_catalog(runtime_config, args)
        return
    if args.subparser == "encrypt-graphs":
        command_encrypt_graphs(args)
        return
    if args.subparser == "access":
        command_access(runtime_config, args)
        return

    # === Server initialization below ===

    # Set up logging with the specified level
    log_format = "%(asctime)s [%(levelname)s] [%(name)s] - %(message)s"
    handlers = []

    # Console handler - always enabled
    console_handler = logging.StreamHandler()
    console_handler.setLevel(getattr(logging, args.log_level.upper()))
    console_handler.setFormatter(logging.Formatter(log_format))
    handlers.append(console_handler)

    # File handler - only if --debug-save-log is specified
    if args.debug_save_log:
        # Create logs directory
        log_dir = pathlib.Path("logs")
        log_dir.mkdir(exist_ok=True)

        # Generate automatic log file name with timestamp and PID
        log_file_name = (
            f"nonoha_engine_{time.strftime('%Y%m%d_%H%M%S')}_{os.getpid()}.log"
        )
        log_file_path = log_dir / log_file_name

        # File handler - uses the same log level as console
        file_handler = logging.FileHandler(log_file_path, encoding="utf-8")
        file_handler.setLevel(getattr(logging, args.log_level.upper()))
        file_handler.setFormatter(logging.Formatter(log_format))
        handlers.append(file_handler)

        # Log to console that we're logging to file
        print(f"Debug logging enabled: {log_file_path.absolute()}")

    # Configure root logger
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()), handlers=handlers
    )

    # Set process priority for optimal real-time performance
    if runtime_config.auto_set_process_priority:
        _set_process_priority()

    engine_root_path = _engine_root(runtime_config)

    # Resolve editor_html path: CLI argument takes priority, fallback to engine_root_path/editor_html
    if args.editor_html_path is not None:
        editor_html_path = pathlib.Path(args.editor_html_path)
    else:
        editor_html_path = engine_root_path / "editor_html"

    # Set default VNF file path if not provided
    if args.vnf_file_path is None:
        args.vnf_file_path = str(engine_root_path / "flows/default.vnf")

    logging.info(f"nonoha-engine v{__version__}")
    logging.info(f"Engine root path: {engine_root_path}")
    # logging.info(f"{sys.argv}")
    # print(sys.getrecursionlimit())

    logging.info(f"Process ID: {os.getpid()}")

    # Environment values: the .env goes into os.environ now, once, before
    # plugins load and before any thread starts (setenv is not thread-safe).
    # Later changes only swap nonoha_core.environment's snapshot.
    env_settings = EnvSettings(
        env_file.resolve(args.env_file or runtime_config.env_file, runtime_config.app_id),
        readonly=args.readonly,
    )
    env_settings.load_into_process()
    # The address people open the engine at (nodes build links from it). With
    # --port 0 the port is known only once the server listens: set then.
    try:
        external_url = parse_external_url(args.external_url) if args.external_url else None
    except ValueError as e:
        raise SystemExit(str(e)) from None
    if args.port:
        set_in_process(engine_url(external_url, args.host, args.port))

    node_registry = NodeRegistry()
    cipher = GraphCipher(runtime_config.graph_key) if runtime_config.graph_key else None
    node_flow_instance = nonoha_engine.node_flow.node_flow.NodeFlow(node_registry, cipher)
    node_flow_instance.readonly = args.readonly
    if args.readonly:
        logging.info("Read-only mode enabled")

    # Who may do what: the program's values are the most a start allows
    try:
        anonymous_level = Level.parse(runtime_config.anonymous_level)
        if args.anonymous_level is not None:
            anonymous_level = min(anonymous_level, Level.parse(args.anonymous_level))
        access = Access(
            resolve_list_path(args.access_file or runtime_config.access_file, runtime_config.app_id),
            anonymous_level=anonymous_level,
            full_tokens=tuple(runtime_config.full_tokens),
            readonly=args.readonly,
            fallback_id=runtime_config.app_id,
        )
        access.open()
    except (AccessError, ValueError) as e:
        raise SystemExit(f"Access: {getattr(e, 'message', e)}") from None
    logging.info(f"Clients without a token: {access.anonymous_level.label}")

    plugin_host = PluginHost()
    inspector_enabled = (
        runtime_config.inspector_enabled if args.inspector is None else args.inspector == "on"
    )
    logging.info(f"Inspector: {'on' if inspector_enabled else 'off'}")

    allow_hosts = tuple(runtime_config.allow_hosts) + tuple(args.allow_hosts)
    allow_origins = tuple(runtime_config.allow_origins) + tuple(args.allow_origins)
    if allow_hosts:
        logging.info(f"Allowed host names: {', '.join(allow_hosts)}")
    if allow_origins:
        logging.info(f"Allowed origins: {', '.join(allow_origins)}")
    _warn_exposure(args.host, allow_hosts, access.anonymous_level)

    # Create command queue and shutdown event for stdin monitoring
    command_queue = queue.Queue()
    shutdown_event = threading.Event()

    # Start stdin monitor thread as daemon
    # Daemon thread will automatically terminate when main program exits
    stdin_thread = threading.Thread(
        target=stdin_monitor,
        args=(command_queue, shutdown_event),
        daemon=True,  # Important: daemon thread won't block program exit
    )
    stdin_thread.start()

    server = None
    try:
        app, has_editor_html, has_app_html = await _generate_app(
            node_registry,
            node_flow_instance,
            engine_root_path,
            pathlib.Path(args.vnf_file_path),
            plugin_host,
            runtime_config,
            _plugins_path(args, runtime_config),
            editor_html_path=editor_html_path,
            inspector_enabled=inspector_enabled,
            allow_origins=allow_origins,
            allow_hosts=allow_hosts,
            env_settings=env_settings,
            lan_origins=not is_loopback_bind(args.host),
            continue_on_graph_error=args.on_graph_error == "continue",
            access=access,
        )
        config = uvicorn.Config(
            app,
            host=args.host,
            port=args.port,
            loop="asyncio",
            ws="websockets-sansio",
            ws_per_message_deflate=False,
        )
        server = uvicorn.Server(config)

        # Start server task
        server_task = asyncio.create_task(server.serve())

        # Wait for server to be ready to get actual port
        while not server.started:
            await asyncio.sleep(0.1)

        # Cleanup stale .trash and .uploads in all graph data dirs
        for graph in node_flow_instance.graphs.values():
            storage = graph.data_storage
            if storage is None:
                continue
            asyncio.create_task(asyncio.to_thread(storage.purge_stale))

        # Get actual port (important when args.port is 0)
        actual_port = args.port
        if server.servers and server.servers[0].sockets:
            actual_port = server.servers[0].sockets[0].getsockname()[1]

        if not args.port:
            environment.update({ENGINE_URL_NAME: engine_url(external_url, args.host, actual_port)})
        server_uri = f"{args.host}:{actual_port}"
        # Use 127.0.0.1 for inspector when binding to all interfaces (0.0.0.0)
        inspector_host = "127.0.0.1" if args.host == "0.0.0.0" else args.host
        inspector_uri = f"{inspector_host}:{actual_port}"

        logger.info(
            f"\n"
            f"═════════════════════════════════════════════\n"
            f"nonoha-engine v{__version__}\n"
            f"─────────────────────────────────────────────\n"
            f"API Server:\n"
            f"  • Binding: http://{server_uri}\n"
            + (
                f"─────────────────────────────────────────────\n"
                f"Editor:\n"
                f"  • http://{inspector_uri}/editor?engine-uri={inspector_uri}\n"
                if has_editor_html
                else ""
            )
            + (
                f"─────────────────────────────────────────────\n"
                f"Custom App:\n"
                f"  • http://{inspector_uri}/app\n"
                if has_app_html
                else ""
            )
            + (
                f"─────────────────────────────────────────────\n"
                f"From elsewhere:\n"
                f"  • {external_url}" + ("/app" if has_app_html else "") + "\n"
                if external_url
                else ""
            )
            + f"─────────────────────────────────────────────\n"
            f"Press Ctrl+C to stop\n"
            f"═════════════════════════════════════════════\n"
        )

        # Check for shutdown commands while server is running
        while not server_task.done():
            # Check for signal-based shutdown
            if shutdown_event_signal.is_set():
                logging.info("Shutdown signal received, stopping server...")
                server.should_exit = True
                break

            # Check for stdin command
            try:
                # Check command queue with timeout
                command = command_queue.get_nowait()
                if command == "shutdown":
                    logging.info("Initiating graceful shutdown from stdin command...")
                    server.should_exit = True
                    break
            except queue.Empty:
                pass

            # Small sleep to prevent busy waiting
            await asyncio.sleep(0.1)

        # Wait for server to finish
        try:
            await server_task
        except asyncio.CancelledError:
            logging.info("Server task cancelled")
            raise
    except KeyboardInterrupt:
        logging.info("main() - KeyboardInterrupt")
    except asyncio.CancelledError:
        logging.info("main() - asyncio.CancelledError")
    except BaseException as e:
        logging.error(f"main() - Unexpected error: {e}")
        logging.error(traceback.format_exc())
    except:
        logging.error("main() - Unknown error occurred")
    finally:
        # Signal stdin thread to stop
        shutdown_event.set()

        logging.info("Exiting main(). See you ;)")
        logging.info("Finalizing... please wait.")

        # In the flow's turn (an operation under way is done first); the graphs
        # have ended then: definitions on disk, files closed, child processes gone
        await node_flow_instance.shut_down()
        await plugin_host.finalize()
        access.close()
        logging.info("Finishing... please wait")

        await asyncio.sleep(3)

        logging.info("Finished. Bye ;)")

    # sys.exit(0)


def _utf8_stdio() -> None:
    """The engine reads and writes UTF-8 on its standard streams.

    Python 3.11 uses the locale's encoding when a stream is a pipe (cp1252,
    cp932 on Windows): a host reading the output as UTF-8 would see garbled
    text, and print() could fail on a character the code page lacks. A
    stream that is missing (a windowed build) or cannot be reconfigured is
    left alone.
    """
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="backslashreplace")


def run(runtime_config: RuntimeConfig):
    _utf8_stdio()
    loop = asyncio.get_event_loop()

    try:
        # asyncio.run(main()) # <- 終了時に非同期のfinalize()がすべて実行されない.
        loop.run_until_complete(main(runtime_config))
    except KeyboardInterrupt:
        logging.info("run() - KeyboardInterrupt")
        pass

    logger.info("run() - Exit")
