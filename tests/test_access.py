"""Access: levels, tokens, the token list, hidden graphs and data links (docs: "Access")."""

import asyncio
import json
import os
import pathlib
import re
import threading
import urllib.error
import urllib.request

import numpy as np
import pytest
from fastapi import FastAPI
from fastapi.routing import APIRoute, APIWebSocketRoute
from starlette.routing import Match

from nonoha_core.node_registry import NodeRegistry

from nonoha_engine.access import Access, AccessError, Level, TokenList, editing_list, presented_token, token_hash
from nonoha_engine.node_flow.node_flow import NodeFlow
from nonoha_engine.node_flow.router import ROUTE_LEVELS, generate_router

# core (hidden): in -> Abs -> out
CORE = {
    "properties": {},
    "nodes": {"Abs_1": {"type": "Abs", "properties": {}}},
    "inputs": {"in": {"types": ["f32"]}},
    "outputs": {"out": {"types": ["f32"]}},
    "edges": [{"source": ".in", "target": "Abs_1.value"}, {"source": "Abs_1.value", "target": ".out"}],
    "hidden": True,
}
# main (visible): x -> GraphProxy(core) -> y
MAIN = {
    "properties": {},
    "nodes": {"Core": {"type": "GraphProxy", "properties": {"graph_name": "core"}}},
    "inputs": {"x": {"types": ["f32"]}},
    "outputs": {"y": {"types": ["f32"]}},
    "edges": [{"source": ".x", "target": "Core.in"}, {"source": "Core.out", "target": ".y"}],
}


def write_flow(root: pathlib.Path) -> pathlib.Path:
    vnf = root / "default.vnf"
    for name, definition in (("core", CORE), ("main", MAIN)):
        graph_dir = vnf / "graphs" / f"{name}.vng"
        (graph_dir / "data" / "reports").mkdir(parents=True)
        (graph_dir / "graph.json").write_text(json.dumps(definition), encoding="utf-8")
    (vnf / "graphs" / "main.vng" / "data" / "reports" / "a.md").write_text("# report", encoding="utf-8")
    (vnf / "graphs" / "main.vng" / "data" / "secret.txt").write_text("not in the link", encoding="utf-8")
    (vnf / "flow.json").write_text(json.dumps({"graphs": ["core", "main"]}), encoding="utf-8")
    return vnf


# -- the route table ------------------------------------------------------------------------------


def test_every_route_has_a_level_and_the_table_names_only_routes():
    router = generate_router(NodeFlow(NodeRegistry()))
    routes = set()
    for route in router.routes:
        if isinstance(route, APIRoute):
            routes |= {(method, route.path) for method in route.methods if method != "HEAD"}
        elif isinstance(route, APIWebSocketRoute):
            routes.add(("WS", route.path))
    assert routes - set(ROUTE_LEVELS) == set(), "routes without a level"
    assert set(ROUTE_LEVELS) - routes == set(), "levels of routes that do not exist"


def test_the_value_routes_are_matched_first_and_each_path_reaches_its_own_route():
    """A request is matched against the routes in order: what a client may send or
    read as often as values change comes first, and no path reaches another route."""
    app = FastAPI()
    app.include_router(generate_router(NodeFlow(NodeRegistry())))
    routes = [r for r in app.router.routes if isinstance(r, (APIRoute, APIWebSocketRoute))]
    assert [(m, r.path) for r in routes[:3] for m in r.methods] == [
        ("PATCH", "/node-flow/graphs/{graph_name}/nodes/{node_name}/properties"),
        ("PATCH", "/node-flow/graphs/{graph_name}/properties"),
        ("GET", "/node-flow/graphs/{graph_name}/outputs/{output_name}/values"),
    ]
    for route in routes:
        path = re.sub(r"\{[^}]+\}", "x", re.sub(r"\{[^}:]+:path\}", "a/b.txt", route.path))
        if isinstance(route, APIWebSocketRoute):
            scopes = [{"type": "websocket", "path": path, "root_path": ""}]
        else:
            scopes = [{"type": "http", "path": path, "root_path": "", "method": m} for m in route.methods]
        for scope in scopes:
            first = next(r for r in app.router.routes if r.matches(scope)[0] is Match.FULL)
            assert first is route, (scope.get("method", "WS"), route.path, first.path)


def test_interact_reads_the_flow_and_exchanges_values_but_stores_nothing():
    """The line between interact and use: every reading route of the flow is open at interact, and
    the only other routes there exchange values or sign a link; whatever is stored needs use."""
    for (method, path), level in ROUTE_LEVELS.items():
        if method == "GET" and path != "/node-flow/tokens":  # the token list is managed at full
            assert level <= Level.INTERACT, (method, path)
    assert {key for key, level in ROUTE_LEVELS.items() if level is Level.INTERACT and key[0] != "GET"} == {
        ("WS", "/node-flow/graphs/{graph_name}/endpoint/ws"),
        ("POST", "/node-flow/graphs/{graph_name}/data-links"),
    }
    # The inspector stays at use: its sessions are few and shared with the editor
    assert ROUTE_LEVELS[("WS", "/node-flow/graphs/{graph_name}/inspector/ws")] is Level.USE
    assert [Level.parse(label).label for label in ("none", "interact", "use", "full")] == ["none", "interact", "use", "full"]
    assert Level.NONE < Level.INTERACT < Level.USE < Level.FULL


# -- what a request presents -----------------------------------------------------------------------


def test_a_token_comes_from_the_header_or_a_websocket_subprotocol():
    assert presented_token({"type": "http", "headers": [(b"authorization", b"Bearer nnt_a")]}) == "nnt_a"
    assert presented_token({"type": "http", "headers": [(b"authorization", b"Basic xyz")]}) is None
    # A browser sends its subprotocols in one header, which this server hands over unsplit
    ws = {"type": "websocket", "headers": [(b"sec-websocket-protocol", b"nonoha, nonoha.token.nnt_b")]}
    assert presented_token(ws) == "nnt_b"
    assert presented_token({"type": "http", "headers": [(b"sec-websocket-protocol", b"nonoha.token.nnt_b")]}) is None


# -- the token list ----------------------------------------------------------------------------------


def test_the_list_keeps_hashes_and_one_writer(tmp_path):
    path = tmp_path / "access.json"
    with editing_list(path) as token_list:
        record, token = token_list.issue("app", Level.USE)
    text = path.read_text(encoding="utf-8")
    assert token not in text and token_hash(token) in text
    assert TokenList.read(path).tokens[0].level is Level.USE

    async def run():
        access = Access(path, anonymous_level=Level.NONE)
        access.open()
        try:
            assert access.client(token).level is Level.USE
            assert access.client(None).level is Level.NONE
            assert access.client("nnt_unknown").rejected
            # A running engine is the list's only writer
            with pytest.raises(AccessError, match="engine runs"):
                with editing_list(path):
                    pass
            # A second engine on the same list does not start
            other = Access(path)
            with pytest.raises(AccessError, match="Another engine"):
                other.open()
        finally:
            access.close()
        with editing_list(path) as token_list:  # free again
            assert len(token_list.tokens) == 1

    asyncio.run(run())


def test_the_anonymous_level_is_the_narrowest(tmp_path):
    path = tmp_path / "access.json"
    with editing_list(path) as token_list:
        token_list.anonymous_level = Level.FULL
    access = Access(path, anonymous_level=Level.USE)
    access.open()
    try:
        assert access.anonymous_level is Level.USE  # the start allows no more than use
    finally:
        access.close()
    with editing_list(path) as token_list:
        token_list.anonymous_level = Level.NONE
    access = Access(path, anonymous_level=Level.FULL)
    access.open()
    try:
        assert access.anonymous_level is Level.NONE  # the list narrows it
    finally:
        access.close()


def test_built_in_full_tokens_leave_the_list_use_tokens_only(tmp_path):
    path = tmp_path / "access.json"
    with editing_list(path) as token_list:
        _, full = token_list.issue("someone", Level.FULL)
    built_in = "nnt_built_in_token"
    access = Access(path, full_tokens=(token_hash(built_in),))
    with pytest.raises(ValueError, match="full tokens"):
        access.open()

    path.unlink()

    async def run():
        access = Access(path, anonymous_level=Level.USE, full_tokens=(token_hash(built_in),))
        access.open()
        try:
            assert access.client(built_in).level is Level.FULL
            with pytest.raises(AccessError, match="built with"):
                await access.issue("mine", Level.FULL)
            record, token = await access.issue("tablet", Level.USE)
            assert access.client(token).level is Level.USE
        finally:
            access.close()

    asyncio.run(run())


def test_a_read_only_engine_does_not_change_its_tokens(tmp_path):
    async def run():
        access = Access(tmp_path / "access.json", readonly=True)
        access.open()
        try:
            with pytest.raises(AccessError) as refused:
                await access.issue("x", Level.USE)
            assert refused.value.status == 409
        finally:
            access.close()

    asyncio.run(run())


# -- over HTTP and WebSocket, against a real server --------------------------------------------------


def start_engine(vnf: pathlib.Path, list_path: pathlib.Path, env_settings=None) -> dict:
    """A real server with the token list at ``list_path``: {"port", "access", "stop"}."""
    import uvicorn

    import nonoha_engine
    from nonoha_engine.plugin_management.plugin_host import PluginHost
    from nonoha_engine.runtime_config import RuntimeConfig

    holder = {}
    ready = threading.Event()

    def serve():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def main():
            access = Access(list_path)
            access.open()
            holder["access"] = access
            registry = NodeRegistry()
            app, _, _ = await nonoha_engine._generate_app(
                registry, NodeFlow(registry), pathlib.Path(nonoha_engine.__file__).parents[1], vnf, PluginHost(),
                RuntimeConfig(), None, editor_html_path=None, access=access, env_settings=env_settings,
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

    def stop():
        holder["server"].should_exit = True
        thread.join(10)

    return {"port": holder["port"], "access": holder["access"], "stop": stop}


@pytest.fixture
def engine(tmp_path):
    """A server whose list says: anonymous level none, a full, a use and an interact token."""
    vnf = write_flow(tmp_path)
    list_path = tmp_path / "access.json"
    with editing_list(list_path) as token_list:
        token_list.anonymous_level = Level.NONE  # the list narrows it; the start allows full
        _, full = token_list.issue("admin", Level.FULL)
        use_record, use = token_list.issue("app", Level.USE)
        _, interact = token_list.issue("visitors", Level.INTERACT)
    server = start_engine(vnf, list_path)
    yield {"port": server["port"], "full": full, "use": use, "use_id": use_record.id, "interact": interact}
    server["stop"]()


def call(engine, method, path, token=None, body=None, prefix="/node-flow"):
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(
        f"http://127.0.0.1:{engine['port']}{prefix}{path}", method=method,
        data=None if body is None else json.dumps(body).encode(), headers=headers,
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            data = response.read()
            return response.status, (json.loads(data) if response.headers.get_content_type() == "application/json" else data), response.headers
    except urllib.error.HTTPError as e:
        data = e.read()
        return e.code, (json.loads(data) if data.startswith(b"{") else data), e.headers


def test_levels_and_hidden_graphs_over_http(engine):
    status, _, headers = call(engine, "GET", "/graphs")
    assert status == 401 and headers["WWW-Authenticate"].startswith("Bearer")
    status, body, _ = call(engine, "GET", "/graphs", token="nnt_unknown")
    assert status == 401 and body["detail"]["reason"] == "token"

    # use: the visible graph only; inside the hidden one is refused, its name is not secret
    assert call(engine, "GET", "/graphs", engine["use"])[:2] == (200, ["main"])
    status, body, _ = call(engine, "GET", "/graphs/core/nodes", engine["use"])
    assert status == 403 and body["detail"]["reason"] == "hidden"
    assert call(engine, "GET", "/graphs/main/nodes", engine["use"])[0] == 200
    status, body, _ = call(engine, "GET", "/flow", engine["use"])
    assert [g["name"] for g in body["graphs"]] == ["main"]
    status, body, _ = call(engine, "POST", "/graphs/main/stop", engine["use"])
    assert status == 403 and body["detail"]["reason"] == "level"

    # full: everything
    status, body, _ = call(engine, "GET", "/graphs", engine["full"])
    assert sorted(body) == ["core", "main"]
    assert call(engine, "GET", "/graphs/core/nodes", engine["full"])[0] == 200

    # Before a token: who am I, and what the engine wants
    status, body, _ = call(engine, "GET", "/tokens/me", "nnt_unknown")
    assert body == {"level": "none", "id": None, "name": None, "rejected": True}
    status, body, _ = call(engine, "GET", "/capabilities")
    assert body["access"]["anonymous_level"] == "none" and body["access"]["id"]
    # The API's pages (a CDN script on the engine's origin) are not served
    assert call(engine, "GET", "/docs", prefix="")[0] == 404


def test_tokens_through_the_api(engine):
    status, body, _ = call(engine, "POST", "/tokens", engine["full"], {"name": "tablet", "level": "use"})
    assert status == 200 and body["token"].startswith("nnt_")
    tablet = body["token"]
    assert call(engine, "GET", "/graphs", tablet)[:2] == (200, ["main"])
    listed = call(engine, "GET", "/tokens", engine["full"])[1]
    assert {t["name"] for t in listed} == {"admin", "app", "visitors", "tablet"} and "token" not in listed[0]
    assert call(engine, "DELETE", f"/tokens/{body['id']}", engine["full"])[0] == 200
    assert call(engine, "GET", "/graphs", tablet)[0] == 401
    # A use token does not manage tokens
    assert call(engine, "GET", "/tokens", engine["use"])[0] == 403

    # Anyone may use the flow once the anonymous level says so
    assert call(engine, "PUT", "/access/anonymous-level", engine["full"], {"level": "use"})[0] == 200
    assert call(engine, "GET", "/graphs")[:2] == (200, ["main"])


def test_websockets_take_the_token_as_a_subprotocol_and_close_when_it_is_revoked(engine):
    from websockets.exceptions import ConnectionClosed, InvalidStatus
    from websockets.sync.client import connect

    url = f"ws://127.0.0.1:{engine['port']}/node-flow/graphs/main/endpoint/ws"
    with pytest.raises(InvalidStatus):
        connect(url, open_timeout=5).close()  # no token
    with pytest.raises(InvalidStatus):
        connect(f"ws://127.0.0.1:{engine['port']}/node-flow/graphs/core/endpoint/ws",
                subprotocols=["nonoha", f"nonoha.token.{engine['use']}"], open_timeout=5).close()  # hidden

    with connect(url, subprotocols=["nonoha", f"nonoha.token.{engine['use']}"], open_timeout=5) as socket:
        assert socket.subprotocol == "nonoha"  # answered, or a browser would drop it
        assert call(engine, "DELETE", f"/tokens/{engine['use_id']}", engine["full"])[0] == 200
        with pytest.raises(ConnectionClosed):
            socket.recv(timeout=5)


def test_data_links_open_what_they_name_until_the_token_goes(engine):
    status, body, _ = call(engine, "POST", "/graphs/main/data-links", engine["use"], {"path": "reports/"})
    assert status == 200
    url = body["url"]
    assert url.startswith("/node-flow/data-links/") and url.endswith("/reports/")
    status, data, headers = call(engine, "GET", url + "a.md", prefix="")
    assert status == 200 and data == b"# report"
    assert headers["referrer-policy"] == "no-referrer" and headers["content-security-policy"] == "sandbox"
    assert headers["cache-control"] == "no-cache"  # a page that reads it again sees what it is now
    assert call(engine, "GET", url.removesuffix("reports/") + "secret.txt", prefix="")[0] == 403  # not under it
    assert call(engine, "GET", "/graphs/core/data-links", engine["use"])[0] == 405  # no such route, hidden or not
    status, body, _ = call(engine, "POST", "/graphs/core/data-links", engine["use"], {"path": "reports/"})
    assert status == 403  # a hidden graph's data
    assert call(engine, "DELETE", f"/tokens/{engine['use_id']}", engine["full"])[0] == 200
    assert call(engine, "GET", url + "a.md", prefix="")[0] == 403


def test_an_interact_token_reads_and_sends_values_but_changes_nothing_stored(engine):
    from websockets.exceptions import InvalidStatus
    from websockets.sync.client import connect

    token = engine["interact"]
    assert call(engine, "GET", "/tokens/me", token)[1]["level"] == "interact"
    assert call(engine, "GET", "/graphs", token)[:2] == (200, ["main"])
    assert call(engine, "GET", "/graphs/main/nodes", token)[0] == 200
    assert call(engine, "GET", "/graphs/core/nodes", token)[1]["detail"]["reason"] == "hidden"
    assert call(engine, "GET", "/graphs/main/data/reports/a.md?raw", token)[:2] == (200, b"# report")
    assert call(engine, "POST", "/graphs/main/data-links", token, {"path": "reports/a.md"})[0] == 200
    for method, path, body in (
        ("PATCH", "/graphs/main/properties", {}),
        ("PUT", "/graphs/main/data/new.txt", {}),
        ("DELETE", "/graphs/main/data/reports/a.md", None),
        ("PUT", "/env/TEST_VALUE", {"value": "v"}),
        ("POST", "/graphs/main/stop", None),
        ("POST", "/tokens", {"name": "more", "level": "interact"}),
    ):
        status, body, _ = call(engine, method, path, token, body)
        assert status == 403 and body["detail"]["reason"] == "level", (method, path)

    base = f"ws://127.0.0.1:{engine['port']}/node-flow/graphs/main"
    with connect(f"{base}/endpoint/ws", subprotocols=["nonoha", f"nonoha.token.{token}"], open_timeout=5) as socket:
        assert socket.subprotocol == "nonoha"
    with pytest.raises(InvalidStatus):
        connect(f"{base}/inspector/ws", subprotocols=["nonoha", f"nonoha.token.{token}"], open_timeout=5).close()

    # Issued like any other token (issuing is full)
    status, body, _ = call(engine, "POST", "/tokens", engine["full"], {"name": "more visitors", "level": "interact"})
    assert status == 200 and body["level"] == "interact"
    assert call(engine, "GET", "/graphs", body["token"])[:2] == (200, ["main"])


def start_engine_with_env(tmp_path, env_text: bytes) -> tuple[dict, dict, pathlib.Path]:
    """A server whose visible graph declares TEST_A, its .env in a folder of its own holding ``env_text``:
    (server, tokens by level label, the .env)."""
    from nonoha_engine.env_settings import EnvSettings

    vnf = write_flow(tmp_path)
    sender = vnf / "graphs" / "sender.vng"
    sender.mkdir()
    (sender / "graph.json").write_text(json.dumps({
        "properties": {}, "inputs": {}, "outputs": {}, "edges": [],
        "nodes": {"Send": {"type": "PortValuesSend", "properties": {
            "url": "ws://127.0.0.1:9/none", "target_port": "x", "auto_reconnect": False, "token_env": "TEST_A",
        }}},
    }), encoding="utf-8")
    (vnf / "flow.json").write_text(json.dumps({"graphs": ["core", "main", "sender"]}), encoding="utf-8")
    folder = tmp_path / "user-folder"
    folder.mkdir()
    env_path = folder / ".env"
    env_path.write_bytes(env_text)
    settings = EnvSettings(env_path)
    settings.load_into_process()
    list_path = tmp_path / "access.json"
    tokens = {}
    with editing_list(list_path) as token_list:
        token_list.anonymous_level = Level.NONE
        for level in (Level.FULL, Level.USE, Level.INTERACT):
            tokens[level.label] = token_list.issue(level.label, level)[1]
    return start_engine(vnf, list_path, env_settings=settings), tokens, env_path


def test_below_full_the_environment_file_is_named_not_located(tmp_path):
    """Where the file is may name the OS user (its folder); a client below full is told its name only."""
    os.environ.pop("TEST_A", None)
    server, tokens, env_path = start_engine_with_env(tmp_path, b"TEST_A=\xff\n")  # not UTF-8: unreadable
    folder = str(env_path.parent)
    try:
        engine = {"port": server["port"]}
        body = call(engine, "GET", "/env", tokens["full"])[1]
        assert body["file"] == str(env_path)
        assert folder in {i["name"]: i for i in body["items"]}["TEST_A"]["reason"]  # why it cannot be written
        for label in ("use", "interact"):
            status, body, _ = call(engine, "GET", "/env", tokens[label])
            assert status == 200 and body["file"] == ".env"
            assert {i["name"]: i for i in body["items"]}["TEST_A"]["reason"].startswith("Cannot read .env")
            assert folder not in json.dumps(body)
        # A write that is refused says why, without the folder either
        status, body, _ = call(engine, "PUT", "/env/TEST_A", tokens["use"], {"value": "v"})
        assert status == 409 and "Cannot read .env" in body["detail"] and folder not in json.dumps(body)
    finally:
        server["stop"]()
        os.environ.pop("TEST_A", None)


def test_below_use_no_environment_value_is_writable(tmp_path):
    """The status a client gets says what it may write: below use nothing, with the reason."""
    os.environ.pop("TEST_A", None)
    server, tokens, _ = start_engine_with_env(tmp_path, b"TEST_A=old\n")
    try:
        engine = {"port": server["port"]}
        body = call(engine, "GET", "/env", tokens["use"])[1]
        assert body["writable"] and {i["name"]: i for i in body["items"]}["TEST_A"]["writable"]
        body = call(engine, "GET", "/env", tokens["interact"])[1]
        item = {i["name"]: i for i in body["items"]}["TEST_A"]
        assert not body["writable"] and not item["writable"] and "access level use" in item["reason"]
        assert call(engine, "PUT", "/env/TEST_A", tokens["interact"], {"value": "v"})[0] == 403
    finally:
        server["stop"]()
        os.environ.pop("TEST_A", None)  # the engine put the file's value into the process


# -- a node of a visible graph does not reach inside a hidden one -------------------------------------

CONTROL = {
    "properties": {},
    "nodes": {"Control": {"type": "GraphControl", "properties": {}}},
    "inputs": {}, "outputs": {}, "edges": [],
}


def test_port_values_send_presents_the_token_its_environment_value_names(engine):
    from nonoha_core import environment

    from nonoha_engine.node_flow.nodes.graph_nodes import PortValuesSendNode

    async def connects(token_env: str) -> bool:
        node = PortValuesSendNode("send")
        node.set_properties({
            "url": f"ws://127.0.0.1:{engine['port']}/node-flow/graphs/main/endpoint/ws",
            "target_port": "x", "auto_reconnect": False, "token_env": token_env,
        })
        node._do_activate()  # a node connects while it runs
        try:
            for _ in range(200):
                await asyncio.sleep(0.05)
                if node._is_connected:
                    return True
                if node._connection_task is not None and node._connection_task.done():
                    return False
            return False
        finally:
            node._do_finalize()
            await node.wait_finalized()

    async def run():
        assert node_doc_env("ENGINE_TOKEN") == ["ENGINE_TOKEN"]  # declared: hosts list it to be set
        with environment.using({"ENGINE_TOKEN": engine["use"]}):
            assert await connects("ENGINE_TOKEN")
            assert not await connects("")  # no token: the engine lets no one in without one
        with environment.using({}):
            assert not await connects("ENGINE_TOKEN")  # the value is not set

    def node_doc_env(name):
        return [env.name for env in PortValuesSendNode.describe({"token_env": name}).env]

    asyncio.run(run())


def test_port_values_send_has_a_connection_only_while_it_runs():
    """A node that is built makes none (a definition is also built only to see
    whether it builds), and one that ends leaves no connection task behind."""
    from nonoha_engine.node_flow.nodes.graph_nodes import PortValuesSendNode

    properties = {"url": "ws://127.0.0.1:9/nowhere", "target_port": "x"}

    async def run():
        tasks = len(asyncio.all_tasks())
        built = PortValuesSendNode("built")
        built.set_properties(properties)
        started = len(asyncio.all_tasks()) - tasks  # nothing is set going, not even to find out
        await asyncio.sleep(0.05)
        only_built = (built._connection_task, started)
        built._do_finalize()
        await built.wait_finalized()

        node = PortValuesSendNode("send")
        node.set_properties(properties)
        node._do_activate()
        node._do_finalize()  # while its connection is being started
        await node.wait_finalized()
        await asyncio.sleep(0.05)
        return only_built, (node._connection_task, node._websocket, len(asyncio.all_tasks()) - tasks)

    only_built, ended = asyncio.run(run())
    assert only_built == (None, 0)
    assert ended == (None, None, 0)


def test_port_values_send_is_told_to_end_its_connection_by_finalize_alone():
    """(A host that does not wait for a node's end still has the connection ended.)"""
    from nonoha_engine.node_flow.nodes.graph_nodes import PortValuesSendNode

    async def run():
        node = PortValuesSendNode("send")
        node.set_properties({"url": "ws://127.0.0.1:9/nowhere", "target_port": "x", "auto_reconnect": True})
        node._do_activate()
        for _ in range(100):
            if node._connection_task is not None:
                break
            await asyncio.sleep(0.01)
        task = node._connection_task
        node._do_finalize()
        await asyncio.sleep(0.05)
        return task.cancelled() or task.done()

    assert asyncio.run(run()) is True


def test_graph_control_in_a_visible_graph_does_not_read_a_hidden_one(tmp_path):
    import nonoha_core.nodes
    from nonoha_engine.node_flow.nodes import flow_nodes

    vnf = write_flow(tmp_path)
    for name, hidden in (("panel", False), ("backstage", True)):
        graph_dir = vnf / "graphs" / f"{name}.vng"
        graph_dir.mkdir()
        (graph_dir / "graph.json").write_text(json.dumps({**CONTROL, "hidden": hidden}), encoding="utf-8")
    (vnf / "flow.json").write_text(json.dumps({"graphs": ["core", "main", "panel", "backstage"]}), encoding="utf-8")

    async def run():
        registry = NodeRegistry()
        nonoha_core.nodes.register_nodes(registry)
        registry.register_node("GraphControl", flow_nodes.GraphControlNode)
        flow = NodeFlow(registry)
        try:
            await flow.load_node_flow_from_path(vnf)
            answers = {}
            for graph_name in ("panel", "backstage"):
                control = flow.get_graph(graph_name).get_node("Control")
                got = []
                control.outputs["result"].subscribe(1, lambda values, got=got: got.append(json.loads(str(values[0][-1]))))
                control.outputs["definition"].subscribe(2, lambda values, got=got: got.append(json.loads(str(values[0][-1]))))
                control.inputs["get"].dispatch([np.array(["core"])])
                answers[graph_name] = got[-1]
            assert answers["panel"]["ok"] is False and answers["panel"]["status"] == 403
            assert answers["backstage"]["definition"]["hidden"] is True  # a hidden graph's node may

            # Nor does it stop, start or replace one
            panel = flow.get_graph("panel").get_node("Control")
            refused = []
            panel.outputs["result"].subscribe(3, lambda values: refused.append(json.loads(str(values[0][-1]))))
            panel.inputs["stop"].dispatch([np.array(["core"])])
            panel.inputs["start"].dispatch([np.array(["core"])])
            panel.inputs["put"].dispatch([np.array([json.dumps({"graph": "core", "definition": CONTROL})])])
            for _ in range(100):
                if len(refused) == 3:
                    break
                await asyncio.sleep(0.01)
            assert [(r["operation"], r["status"]) for r in refused] == [("stop", 403), ("start", 403), ("put", 403)]
            assert flow.get_graph("core") is not None
        finally:
            await flow.shut_down()

    asyncio.run(run())
