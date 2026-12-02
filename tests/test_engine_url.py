"""The engine's address for nodes (NONOHA_ENGINE_URL) and the rule a remote
access bridge relies on: reading routes (GET, HEAD) never change anything."""

import asyncio
import hashlib
import json
import os
import pathlib
import threading
import urllib.error
import urllib.request

import pytest
from fastapi.routing import APIRoute

from nonoha_core import environment
from nonoha_core.node_registry import NodeRegistry

from nonoha_engine.access import Access
from nonoha_engine.engine_url import ENGINE_URL_NAME, engine_url, parse_external_url, set_in_process
from nonoha_engine.node_flow.node_flow import NodeFlow
from nonoha_engine.node_flow.router import generate_router


# -- the value ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "given, expected",
    [
        ("https://abc.dev.nonoha-remote.net", "https://abc.dev.nonoha-remote.net"),
        ("https://ABC.example.com/", "https://abc.example.com"),
        ("http://192.168.1.20:8000", "http://192.168.1.20:8000"),
        ("http://[fe80::1]:8000", "http://[fe80::1]:8000"),
    ],
)
def test_an_external_url_is_an_origin(given, expected):
    assert parse_external_url(given) == expected


@pytest.mark.parametrize(
    "given",
    ["ftp://a.example", "https://", "a.example.com", "https://a.example.com/app", "https://a.example.com?x=1",
     "https://user:pw@a.example.com", "https://a.example.com:99999", "https://a.example.com#top"],
)
def test_anything_else_is_refused(given):
    with pytest.raises(ValueError):
        parse_external_url(given)


def test_without_an_external_url_it_is_this_machines_address():
    assert engine_url(None, "127.0.0.1", 8001) == "http://127.0.0.1:8001"
    assert engine_url(None, "0.0.0.0", 8001) == "http://127.0.0.1:8001"
    assert engine_url(None, "::", 8001) == "http://127.0.0.1:8001"
    assert engine_url(None, "::1", 8001) == "http://[::1]:8001"
    assert engine_url("https://e.example.com", "127.0.0.1", 8001) == "https://e.example.com"


def test_the_engines_value_wins_over_the_os_and_the_env_file(monkeypatch):
    monkeypatch.setenv(ENGINE_URL_NAME, "http://stale:1")  # the OS, or a .env loaded before
    set_in_process("https://e.example.com")
    assert os.environ[ENGINE_URL_NAME] == "https://e.example.com"
    with environment.using({}):
        assert environment.get(ENGINE_URL_NAME) == "https://e.example.com"


def test_clients_cannot_write_it():
    assert environment.name_refusal(ENGINE_URL_NAME) is not None


# -- reading routes change nothing ---------------------------------------------------------------------

GRAPH = {
    "properties": {},
    "nodes": {"Abs_1": {"type": "Abs", "properties": {}}},
    "inputs": {"x": {"types": ["f32"]}},
    "outputs": {"y": {"types": ["f32"]}},
    "edges": [{"source": ".x", "target": "Abs_1.value"}, {"source": "Abs_1.value", "target": ".y"}],
}

# What each path parameter is filled with (names that exist and ones that do not are both fine:
# a refusal changes nothing either)
PARAMETERS = {
    "graph_name": "main",
    "node_name": "Abs_1",
    "output_name": "y",
    "editor_name": "e",
    "model_name": "m",
    "file_path": "reports/a.md",
    "link": "no-such-link",
}


def _tree_digest(root: pathlib.Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        digest.update(str(path.relative_to(root)).encode())
        if path.is_file():
            digest.update(path.read_bytes())
    return digest.hexdigest()


@pytest.fixture
def engine(tmp_path):
    import uvicorn

    import nonoha_engine
    from nonoha_engine.plugin_management.plugin_host import PluginHost
    from nonoha_engine.runtime_config import RuntimeConfig

    vnf = tmp_path / "default.vnf"
    graph_dir = vnf / "graphs" / "main.vng"
    (graph_dir / "data" / "reports").mkdir(parents=True)
    (graph_dir / "graph.json").write_text(json.dumps(GRAPH), encoding="utf-8")
    (graph_dir / "data" / "reports" / "a.md").write_text("# report", encoding="utf-8")
    (vnf / "flow.json").write_text(json.dumps({"graphs": ["main"]}), encoding="utf-8")
    holder = {}
    ready = threading.Event()

    def serve():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def main():
            access = Access(None)  # no token list: nothing to stamp with a last use
            access.open()
            registry = NodeRegistry()
            app, _, _ = await nonoha_engine._generate_app(
                registry, NodeFlow(registry), pathlib.Path(nonoha_engine.__file__).parents[1], vnf, PluginHost(),
                RuntimeConfig(), None, editor_html_path=None, access=access,
            )
            server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=0, loop="asyncio",
                                                   ws="websockets-sansio", ws_per_message_deflate=False, log_level="warning"))
            holder["server"] = server
            task = asyncio.create_task(server.serve())
            while not server.started:
                await asyncio.sleep(0.05)
            holder["port"] = server.servers[0].sockets[0].getsockname()[1]
            ready.set()
            await task
            access.close()

        loop.run_until_complete(main())

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert ready.wait(30), "server did not start"
    yield {"port": holder["port"], "root": tmp_path}
    holder["server"].should_exit = True
    thread.join(10)


def _reading_routes():
    router = generate_router(NodeFlow(NodeRegistry()))
    paths = set()
    for route in router.routes:
        if isinstance(route, APIRoute) and ("GET" in route.methods or "HEAD" in route.methods):
            paths.add(route.path)
    return sorted(paths) + ["/", "/docs", "/redoc"]


def _fill(path: str) -> str:
    for name, value in PARAMETERS.items():
        path = path.replace("{" + name + ":path}", value).replace("{" + name + "}", value)
    assert "{" not in path, f"no value for a parameter of {path}: add it to PARAMETERS"
    return path


def test_reading_routes_change_nothing(engine):
    before = _tree_digest(engine["root"])
    called = 0
    for path in _reading_routes():
        for method in ("GET", "HEAD"):
            request = urllib.request.Request(f"http://127.0.0.1:{engine['port']}{_fill(path)}", method=method)
            try:
                with urllib.request.urlopen(request, timeout=10) as response:
                    response.read()
            except urllib.error.HTTPError as e:
                e.read()
            called += 1
    assert called >= 40
    assert _tree_digest(engine["root"]) == before, "a GET or HEAD route changed a file"
