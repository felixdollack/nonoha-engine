"""Graphs while the engine runs: started, stopped, given another definition;
the startup list on its own; graphs that do not load."""

import asyncio
import copy
import json
import pathlib

import numpy as np
import pytest

import nonoha_core.nodes
from nonoha_core.node import BaseNode
from nonoha_core.node_registry import NodeRegistry

from nonoha_engine.node_flow.node_flow import GraphOperationError, NodeFlow

# source: in -> Abs -> out
SOURCE = {
    "properties": {},
    "nodes": {"Abs_1": {"type": "Abs", "properties": {}}},
    "inputs": {"in": {"types": ["f32"]}},
    "outputs": {"out": {"types": ["f32"]}},
    "edges": [{"source": ".in", "target": "Abs_1.value"}, {"source": "Abs_1.value", "target": ".out"}],
}
# main: x -> GraphProxy(source) -> y
MAIN = {
    "properties": {},
    "nodes": {"GraphProxy_1": {"type": "GraphProxy", "properties": {"graph_name": "source"}}},
    "inputs": {"x": {"types": ["f32"]}},
    "outputs": {"y": {"types": ["f32"]}},
    "edges": [{"source": ".x", "target": "GraphProxy_1.in"}, {"source": "GraphProxy_1.out", "target": ".y"}],
}
# source, version 2: in -> Negative -> out (same ports, another node)
SOURCE_V2 = {
    **SOURCE,
    "nodes": {"Negative_1": {"type": "Negative", "properties": {}}},
    "edges": [{"source": ".in", "target": "Negative_1.values"}, {"source": "Negative_1.values", "target": ".out"}],
}


class StartRecorder(BaseNode):
    """Records activation and finalization; refuses to start when 'fail' is set."""

    events: list[str] = []
    PROPERTIES = {"fail": {"description": "Raise in activate", "data_type": "bool", "default_value": False}}

    def __init__(self, name: str):
        super().__init__(name, "StartRecorder")

    def set_properties(self, properties):
        self.properties.update(properties)

    def activate(self):
        if self.properties["fail"]:
            raise RuntimeError("the device is not there")
        StartRecorder.events.append(f"start {self.name}")

    def finalize(self):
        StartRecorder.events.append(f"stop {self.name}")


def write_vnf(root: pathlib.Path, startup: list[str], graphs: dict[str, dict]) -> pathlib.Path:
    vnf = root / "test.vnf"
    (vnf / "graphs").mkdir(parents=True)
    (vnf / "flow.json").write_text(json.dumps({"graphs": startup}), encoding="utf-8")
    for name, model in graphs.items():
        graph_dir = vnf / "graphs" / f"{name}.vng"
        graph_dir.mkdir()
        (graph_dir / "graph.json").write_text(json.dumps(model), encoding="utf-8")
    return vnf


def make_flow() -> NodeFlow:
    registry = NodeRegistry()
    nonoha_core.nodes.register_nodes(registry)
    registry.register_node("StartRecorder", StartRecorder)
    StartRecorder.events = []
    return NodeFlow(registry)


def run(scenario, tmp_path, startup=("source", "main"), graphs=None, **load):
    async def go():
        vnf = write_vnf(tmp_path, list(startup), graphs or {"source": SOURCE, "main": MAIN})
        flow = make_flow()
        await flow.load_node_flow_from_path(vnf, **load)
        try:
            return await scenario(flow, vnf)
        finally:
            flow.finalize()

    return asyncio.run(go())


def through_main(flow: NodeFlow, value: float) -> float | None:
    """Send ``value`` into main and return what comes out (None: nothing did)."""
    main = flow.get_graph("main")
    received: list[float] = []
    main.outputs["y"].subscribe(99, lambda values: received.append(float(values[0][0])))
    main.inputs["x"].dispatch([np.array([value], dtype=np.float32)])
    main.outputs["y"].unsubscribe(99)
    return received[-1] if received else None


def states(flow: NodeFlow) -> dict[str, tuple[str, bool]]:
    return {g["name"]: (g["state"], g["startup"]) for g in flow.status()["graphs"]}


def test_status_tells_running_stopped_and_listed(tmp_path):
    async def scenario(flow, vnf):
        return flow.status()

    status = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE, "main": MAIN, "_template": SOURCE})
    assert status["readonly"] is False
    assert [(g["name"], g["state"], g["startup"]) for g in status["graphs"]] == [
        ("source", "running", True), ("_template", "stopped", False), ("main", "stopped", False),
    ]


def test_a_graph_that_does_not_load_stops_the_start_unless_told_to_continue(tmp_path):
    broken = {**SOURCE, "nodes": {"Abs_1": {"type": "NoSuchNode", "properties": {}}}}

    async def scenario(flow, vnf):
        return flow.status(), through_main(flow, -1.0)

    with pytest.raises(RuntimeError, match="Failed to load graph 'broken'"):
        run(scenario, tmp_path / "a", startup=["broken", "source", "main"], graphs={"broken": broken, "source": SOURCE, "main": MAIN})

    status, value = run(
        scenario, tmp_path / "b", startup=["broken", "source", "main"],
        graphs={"broken": broken, "source": SOURCE, "main": MAIN}, continue_on_graph_error=True,
    )
    failed = status["graphs"][0]
    assert (failed["name"], failed["state"], failed["startup"]) == ("broken", "failed", True)
    assert "NoSuchNode" in failed["error"]
    assert value == 1.0  # the other graphs run


def test_stop_and_start_keep_the_startup_list_and_the_wiring_of_other_graphs(tmp_path):
    async def scenario(flow, vnf):
        before = through_main(flow, -2.0)
        flow.stop_graph("source")
        stopped = (states(flow)["source"], through_main(flow, -2.0))
        with pytest.raises(GraphOperationError) as twice:
            flow.stop_graph("source")
        flow.start_graph("source")
        with pytest.raises(GraphOperationError) as again:
            flow.start_graph("source")
        after = through_main(flow, -3.0)
        return before, stopped, after, twice.value.status, again.value.status, json.loads((vnf / "flow.json").read_text())

    before, stopped, after, twice, again, listed = run(scenario, tmp_path)
    assert before == 2.0 and after == 3.0
    assert stopped == (("stopped", True), None)  # still on the list; main's value goes nowhere
    assert (twice, again) == (404, 409) and listed == {"graphs": ["source", "main"]}


def test_put_replaces_a_running_graph_and_who_references_it_follows(tmp_path):
    async def scenario(flow, vnf):
        got = flow.graph_definition("source")
        assert got["state"] == "running" and got["definition"]["nodes"] == SOURCE["nodes"]
        result = flow.put_graph_definition("source", SOURCE_V2, base_revision=got["revision"])
        value = through_main(flow, 4.0)
        on_disk = json.loads((vnf / "graphs" / "source.vng" / "graph.json").read_text())
        return got["revision"], result, value, on_disk, flow.status()["graphs"][0]["operation"]

    first, result, value, on_disk, operation = run(scenario, tmp_path)
    assert result["state"] == "running" and result["revision"] != first
    assert value == -4.0  # main's proxy is bound to the new graph
    assert "Negative_1" in on_disk["nodes"] and operation["operation"] == "put" and operation["ok"] is True


def test_put_needs_the_revision_the_definition_was_made_from(tmp_path):
    async def scenario(flow, vnf):
        revision = flow.revision_of("source")
        with pytest.raises(GraphOperationError) as stale:
            flow.put_graph_definition("source", SOURCE_V2, base_revision="0" * 16)
        with pytest.raises(GraphOperationError) as none:
            flow.put_graph_definition("source", SOURCE_V2)
        flow.put_graph_definition("source", SOURCE_V2, base_revision=revision)
        with pytest.raises(GraphOperationError) as old:
            flow.put_graph_definition("source", SOURCE, base_revision=revision)  # made from what is gone
        return stale.value, none.value.status, old.value.status, revision, through_main(flow, 1.0)

    stale, none, old, revision, value = run(scenario, tmp_path)
    assert (stale.status, none, old) == (409, 409, 409) and stale.details == [revision]
    assert value == -1.0


def test_a_definition_that_does_not_build_changes_nothing(tmp_path):
    unknown = {**SOURCE, "nodes": {"Abs_1": {"type": "NoSuchNode", "properties": {}}}}
    bad_edge = {**SOURCE, "edges": [{"source": ".in", "target": "Abs_1.nope"}, {"source": "Abs_1.value", "target": ".out"}]}

    async def scenario(flow, vnf):
        revision = flow.revision_of("source")
        errors = []
        for definition in (unknown, bad_edge, {"nodes": "not a graph"}):
            with pytest.raises(GraphOperationError) as refused:
                flow.put_graph_definition("source", definition, base_revision=revision)
            errors.append(refused.value)
        checked = flow.put_graph_definition("source", SOURCE_V2, base_revision=revision, validate_only=True)
        return errors, checked, flow.revision_of("source") == revision, through_main(flow, -5.0)

    errors, checked, unchanged, value = run(scenario, tmp_path)
    assert [e.status for e in errors] == [422, 422, 422]
    assert "NoSuchNode" in errors[0].details[0] and "edge .in -> Abs_1.nope" in errors[1].details[0]
    assert checked["valid"] is True and unchanged and value == 5.0  # validate_only: nothing was replaced


def test_a_new_definition_that_does_not_start_is_rolled_back(tmp_path):
    working = {"properties": {}, "nodes": {"A": {"type": "StartRecorder", "properties": {}}}, "inputs": {}, "outputs": {}, "edges": []}
    failing = copy.deepcopy(working)
    failing["nodes"]["B"] = {"type": "StartRecorder", "properties": {"fail": True}}

    async def scenario(flow, vnf):
        StartRecorder.events.clear()
        revision = flow.revision_of("device")
        with pytest.raises(GraphOperationError) as refused:
            flow.put_graph_definition("device", failing, base_revision=revision)
        on_disk = json.loads((vnf / "graphs" / "device.vng" / "graph.json").read_text())
        return refused.value, list(StartRecorder.events), on_disk, states(flow)["device"], flow.status()["graphs"][0]["operation"]

    error, events, on_disk, state, operation = run(scenario, tmp_path, startup=["device"], graphs={"device": working})
    assert error.status == 500 and "the earlier definition runs again" in error.message and "the device is not there" in error.details[0]
    # old stopped, new A started, new stopped again (B never started), old started
    assert events == ["stop A", "start A", "stop A", "stop B", "start A"]
    assert list(on_disk["nodes"]) == ["A"] and state == ("running", True)
    assert operation["ok"] is False and operation["operation"] == "put"


def test_put_makes_a_new_graph_with_its_layout_and_the_list_is_changed_on_its_own(tmp_path):
    layout = {"nonoha-editor": {"settings": {"nodes": {"Abs_1": {"type": "BasicEngineNode", "x": 100, "y": 60}}}}}

    async def scenario(flow, vnf):
        flow.put_graph_definition("extra", SOURCE, editor_models=layout)
        flow.put_graph_definition("parked", SOURCE, start=False)
        after_put = states(flow)
        listed_then = json.loads((vnf / "flow.json").read_text())
        flow.set_startup_graphs(["source", "extra", "main"])
        with pytest.raises(GraphOperationError) as missing:
            flow.set_startup_graphs(["source", "nowhere"])
        with pytest.raises(GraphOperationError) as bad_name:
            flow.put_graph_definition("../escape", SOURCE)
        saved = json.loads((vnf / "graphs" / "extra.vng" / "editors" / "nonoha-editor" / "models" / "settings.json").read_text())
        return after_put, listed_then, states(flow), json.loads((vnf / "flow.json").read_text()), missing.value, bad_name.value.status, saved

    after_put, listed_then, after_list, listed, missing, bad_name, saved = run(scenario, tmp_path)
    assert after_put["extra"] == ("running", False) and after_put["parked"] == ("stopped", False)
    assert listed_then == {"graphs": ["source", "main"]}  # putting a graph does not list it
    assert listed == {"graphs": ["source", "extra", "main"]} and after_list["extra"] == ("running", True)
    assert missing.status == 422 and missing.details == ["nowhere"] and bad_name == 422
    assert saved == layout["nonoha-editor"]["settings"]


def test_a_read_only_engine_runs_graphs_but_writes_nothing(tmp_path):
    async def go():
        vnf = write_vnf(tmp_path, ["source", "main"], {"source": SOURCE, "main": MAIN})
        flow = make_flow()
        flow.readonly = True
        await flow.load_node_flow_from_path(vnf)
        revision = flow.revision_of("source")
        flow.stop_graph("source")
        flow.start_graph("source")
        assert flow.put_graph_definition("source", SOURCE_V2, base_revision=revision, validate_only=True)["valid"]
        with pytest.raises(GraphOperationError) as put:
            flow.put_graph_definition("source", SOURCE_V2, base_revision=revision)
        with pytest.raises(GraphOperationError) as listed:
            flow.set_startup_graphs(["source"])
        value = through_main(flow, -6.0)
        flow.finalize()
        return put.value.status, listed.value.status, value, json.loads((vnf / "flow.json").read_text())

    put, listed, value, flow_json = asyncio.run(go())
    assert (put, listed) == (403, 403) and value == 6.0 and flow_json == {"graphs": ["source", "main"]}


def test_status_callbacks_hear_every_operation(tmp_path):
    async def scenario(flow, vnf):
        heard = []
        flow.subscribe_status(1, lambda: heard.append(states(flow)["source"][0]))
        flow.stop_graph("source")
        flow.start_graph("source")
        flow.set_startup_graphs(["main", "source"])
        flow.unsubscribe_status(1)
        flow.stop_graph("source")
        return heard

    assert run(scenario, tmp_path) == ["stopped", "running", "running"]


# -- over HTTP, against a real server on a background thread ------------------------------


def start_server(tmp_path):
    import threading

    import uvicorn

    import nonoha_engine
    from nonoha_engine.plugin_management.plugin_host import PluginHost
    from nonoha_engine.runtime_config import RuntimeConfig

    vnf = write_vnf(tmp_path, ["source", "main"], {"source": SOURCE, "main": MAIN})
    holder = {}
    ready = threading.Event()

    def serve():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def main():
            registry = NodeRegistry()
            app, _, _ = await nonoha_engine._generate_app(
                registry, NodeFlow(registry), pathlib.Path(nonoha_engine.__file__).parents[1], vnf, PluginHost(),
                RuntimeConfig(), None, editor_html_path=None,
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

        loop.run_until_complete(main())

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert ready.wait(30), "server did not start"

    def stop():
        holder["server"].should_exit = True
        thread.join(10)

    return holder["port"], stop


def call(port, method, path, body=None):
    import urllib.error
    import urllib.request

    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/node-flow{path}", method=method,
        data=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def test_the_operations_over_http_and_a_stopped_graphs_connections_are_closed(tmp_path):
    from websockets.exceptions import ConnectionClosed
    from websockets.sync.client import connect

    port, stop = start_server(tmp_path)
    try:
        assert call(port, "GET", "/capabilities")[1]["graph_control"] is True
        status, flow = call(port, "GET", "/flow")
        assert status == 200 and [(g["name"], g["state"]) for g in flow["graphs"]] == [("source", "running"), ("main", "running")]

        status, got = call(port, "GET", "/graphs/source/definition")
        assert status == 200 and got["definition"]["nodes"] == SOURCE["nodes"]
        status, refused = call(port, "PUT", "/graphs/source/definition", {"definition": SOURCE_V2, "base_revision": "0" * 16})
        assert status == 409 and refused["detail"]["details"] == [got["revision"]]
        status, refused = call(port, "PUT", "/graphs/source/definition", {
            "definition": {**SOURCE, "nodes": {"Abs_1": {"type": "NoSuchNode", "properties": {}}}}, "base_revision": got["revision"],
        })
        assert status == 422 and "NoSuchNode" in refused["detail"]["details"][0]

        with connect(f"ws://127.0.0.1:{port}/node-flow/graphs/source/endpoint/ws") as ws:
            status, put = call(port, "PUT", "/graphs/source/definition", {"definition": SOURCE_V2, "base_revision": got["revision"]})
            assert status == 200 and put["state"] == "running"
            with pytest.raises(ConnectionClosed) as closed:
                ws.recv(timeout=5)
            assert closed.value.rcvd.code == 1012  # the graph was replaced: connect again

        status, flow = call(port, "POST", "/graphs/main/stop")
        assert status == 200 and {g["name"]: g["state"] for g in flow["graphs"]}["main"] == "stopped"
        assert call(port, "POST", "/graphs/main/stop")[0] == 404
        assert call(port, "GET", "/graphs")[1] == ["source"]
        status, flow = call(port, "POST", "/graphs/main/start")
        assert status == 200 and call(port, "POST", "/graphs/main/start")[0] == 409

        status, flow = call(port, "PUT", "/flow/startup", {"graphs": ["main"]})
        assert status == 200 and {g["name"]: g["startup"] for g in flow["graphs"]} == {"main": True, "source": False}
        assert json.loads((tmp_path / "test.vnf" / "flow.json").read_text()) == {"graphs": ["main"]}
        assert call(port, "PUT", "/flow/startup", {"graphs": ["nowhere"]})[0] == 422
    finally:
        stop()
