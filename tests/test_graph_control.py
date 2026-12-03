"""Graphs while the engine runs: started, stopped, given another definition;
the startup list on its own; graphs that do not load."""

import asyncio
import copy
import json
import pathlib
import threading
import time

import numpy as np
import pytest

import nonoha_core.nodes
from nonoha_core.data_type import DataType, PortValueType
from nonoha_core.node import BaseNode, GraphReferrer
from nonoha_core.node_registry import NodeRegistry
from nonoha_core.port import StaticTypeInputPort

from nonoha_engine.node_flow.graph_files import GraphFiles
from nonoha_engine.node_flow.node_flow import GraphOperationError, NodeFlow

# What a graph that refers to a graph not in the flow is told (after the name)
NOT_IN_FLOW = ": a graph refers only to graphs in the flow, so it is added after them"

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
    """Records activation, finalization and its end; refuses to start when 'fail' is
    set, and takes 'end_seconds' to end what it held."""

    events: list[str] = []
    PROPERTIES = {
        "fail": {"description": "Raise in activate", "data_type": "bool", "default_value": False},
        "end_seconds": {"description": "How long its end takes", "data_type": "f64", "default_value": 0.0},
        "end_fails": {"description": "Raise in wait_finalized", "data_type": "bool", "default_value": False},
        "asks_to_start": {"description": "A graph it asks the flow to start when it is activated", "data_type": "str", "default_value": ""},
    }
    asked: list[asyncio.Task] = []

    def __init__(self, name: str):
        super().__init__(name, "StartRecorder")

    def set_properties(self, properties):
        self.properties.update(properties)

    def activate(self):
        if self.properties["fail"]:
            raise RuntimeError("the device is not there")
        StartRecorder.events.append(f"start {self.name}")
        if self.properties["asks_to_start"]:
            flow = self.parent_graph.parent_flow
            StartRecorder.asked.append(asyncio.ensure_future(flow.start_graph(self.properties["asks_to_start"])))

    def finalize(self):
        StartRecorder.events.append(f"stop {self.name}")

    async def wait_finalized(self):
        if self.properties["end_fails"]:
            raise RuntimeError("the device does not let go")
        if self.properties["end_seconds"]:
            await asyncio.sleep(self.properties["end_seconds"])
            StartRecorder.events.append(f"ended {self.name}")


class Pointer(BaseNode, GraphReferrer):
    """Refers to a graph without connecting to it; its own type name is not the name it is registered under."""

    PROPERTIES = {"graph_name": {"description": "The graph referred to", "data_type": "str", "default_value": ""}}

    def __init__(self, name: str):
        super().__init__(name, "PointerNode")

    def referenced_graph_names(self):
        return (self.properties["graph_name"],) if self.properties.get("graph_name") else ()

    def set_properties(self, properties):
        self.properties.update(properties)


class Seen(BaseNode):
    """Records what its input is given, and whether its graph's data folder was there by then."""

    values: list[float] = []
    had_data_storage: list[bool] = []

    def __init__(self, name: str):
        super().__init__(name, "Seen")
        port = StaticTypeInputPort("in", [PortValueType(DataType.Any)])
        port.subscribe(id(self), self._on_input)
        self.inputs["in"] = port

    def _on_input(self, values):
        Seen.values.append(float(values[0][0]))
        Seen.had_data_storage.append(self.parent_graph.data_storage is not None)


def recorder(**nodes: dict) -> dict:
    """A graph of StartRecorder nodes: {node name: its properties}."""
    return {
        "properties": {}, "inputs": {}, "outputs": {}, "edges": [],
        "nodes": {name: {"type": "StartRecorder", "properties": properties} for name, properties in nodes.items()},
    }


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
    registry.register_node("Seen", Seen)
    registry.register_node("Pointer", Pointer)
    StartRecorder.events, StartRecorder.asked = [], []
    Seen.values, Seen.had_data_storage = [], []
    return NodeFlow(registry)


def run(scenario, tmp_path, startup=("source", "main"), graphs=None, **load):
    async def go():
        vnf = write_vnf(tmp_path, list(startup), graphs or {"source": SOURCE, "main": MAIN})
        flow = make_flow()
        await flow.load_node_flow_from_path(vnf, **load)
        try:
            return await scenario(flow, vnf)
        finally:
            await flow.shut_down()

    return asyncio.run(go())


def through(flow: NodeFlow, value: float, graph: str = "main", into: str = "x", out_of: str = "y") -> float | None:
    """Send ``value`` into a graph and return what comes out (None: nothing did)."""
    running = flow.get_graph(graph)
    received: list[float] = []
    running.outputs[out_of].subscribe(99, lambda values: received.append(float(values[0][0])))
    running.inputs[into].dispatch([np.array([value], dtype=np.float32)])
    running.outputs[out_of].unsubscribe(99)
    return received[-1] if received else None


def through_source(flow: NodeFlow, value: float) -> float | None:
    return through(flow, value, "source", "in", "out")


def states(flow: NodeFlow) -> dict[str, tuple[str, bool]]:
    return {g["name"]: (g["state"], g["startup"]) for g in flow.status()["graphs"]}


def definition_on_disk(vnf: pathlib.Path, name: str) -> dict:
    return json.loads((vnf / "graphs" / f"{name}.vng" / "graph.json").read_text(encoding="utf-8"))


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
        return flow.status(), through(flow, -1.0)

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


# -- references: a graph runs only while the graphs it refers to run -------------------------


def test_the_startup_list_is_loaded_in_its_order(tmp_path):
    """A graph refers only to graphs started before it: one listed before a
    graph it refers to does not start, saying which. The list stays as written."""
    # relay: x -> GraphProxy(main) -> y
    relay = {
        **MAIN,
        "nodes": {"GraphProxy_1": {"type": "GraphProxy", "properties": {"graph_name": "main"}}},
        "edges": [{"source": ".x", "target": "GraphProxy_1.x"}, {"source": "GraphProxy_1.y", "target": ".y"}],
    }
    graphs = {"source": SOURCE, "main": MAIN, "relay": relay, "alone": recorder(A={})}

    async def scenario(flow, vnf):
        failed = {g["name"]: g["error"] for g in flow.status()["graphs"] if g["state"] == "failed"}
        value = through(flow, -2.0, "relay") if flow.get_graph("relay") else None
        return list(flow.graph_names), failed, value, json.loads((vnf / "flow.json").read_text(encoding="utf-8"))

    listed = ["source", "main", "relay", "alone"]
    assert run(scenario, tmp_path / "a", startup=listed, graphs=graphs) == (listed, {}, 2.0, {"graphs": listed})

    # relay before main, main before source
    listed = ["relay", "alone", "main", "source"]
    order, failed, value, on_disk = run(scenario, tmp_path / "b", startup=listed, graphs=graphs, continue_on_graph_error=True)
    assert order == ["alone", "source"] and value is None and on_disk == {"graphs": listed}
    assert failed == {
        "relay": f"GraphProxy_1: Graph 'main' is not in the flow{NOT_IN_FLOW}",
        "main": f"GraphProxy_1: Graph 'source' is not in the flow{NOT_IN_FLOW}",
    }
    with pytest.raises(RuntimeError, match="Failed to load graph 'relay'"):
        run(scenario, tmp_path / "c", startup=listed, graphs=graphs)


def test_a_graph_is_given_once_what_a_graph_it_refers_to_holds(tmp_path):
    # emitter: says so when it is loaded; watcher: is given what emitter's output holds
    emitter = {
        "properties": {}, "inputs": {}, "outputs": {"out": {"types": ["bool"]}},
        "nodes": {"Loaded": {"type": "GraphLoaded", "properties": {}}},
        "edges": [{"source": "Loaded.loaded", "target": ".out"}],
    }
    watcher = {
        "properties": {}, "inputs": {}, "outputs": {},
        "nodes": {
            "GraphProxy_1": {"type": "GraphProxy", "properties": {"graph_name": "emitter"}},
            "Seen_1": {"type": "Seen", "properties": {}},
        },
        "edges": [{"source": "GraphProxy_1.out", "target": "Seen_1.in"}],
    }

    async def scenario(flow, vnf):
        return list(Seen.values)

    seen = run(scenario, tmp_path, startup=["emitter", "watcher"], graphs={"emitter": emitter, "watcher": watcher})
    assert seen == [1.0]  # once: when watcher opens, emitter holds it already


def test_what_a_node_asks_for_while_the_list_is_loaded_is_done_when_it_is_loaded(tmp_path):
    graphs = {
        "asker": recorder(K={"asks_to_start": "late"}),
        "broken": recorder(A={"end_seconds": 0.1}, B={"fail": True}),  # its end takes a while: the load waits for it
        "late": recorder(L={}),
    }

    async def scenario(flow, vnf):
        (asked,) = await asyncio.gather(*StartRecorder.asked, return_exceptions=True)
        return list(flow.graph_names), list(StartRecorder.events), asked.status

    order, events, asked = run(scenario, tmp_path, startup=["asker", "broken", "late"], graphs=graphs, continue_on_graph_error=True)
    assert order == ["asker", "late"]
    assert events == ["start K", "start A", "stop A", "stop B", "ended A", "start L"]
    assert asked == 409  # the list had started it by then


def test_a_running_graphs_references_are_asked_of_its_nodes(tmp_path):
    """Not looked up by the node's type name, which need not be the name it is registered under."""
    user = {"properties": {}, "inputs": {}, "outputs": {}, "edges": [],
            "nodes": {"Pointer_1": {"type": "Pointer", "properties": {"graph_name": "source"}}}}

    async def scenario(flow, vnf):
        with pytest.raises(GraphOperationError) as stop:
            await flow.stop_graph("source")
        return list(flow.graph_names), stop.value

    order, stop = run(scenario, tmp_path, startup=["source", "user"], graphs={"source": SOURCE, "user": user})
    assert order == ["source", "user"] and (stop.status, stop.details) == (409, ["user"])


def test_a_graph_does_not_start_before_a_graph_its_nodes_refer_to(tmp_path):
    """Not only a proxy: the flow looks up what any node refers to as it adds the graph."""
    user = {"properties": {}, "inputs": {}, "outputs": {}, "edges": [],
            "nodes": {"Pointer_1": {"type": "Pointer", "properties": {"graph_name": "source"}}}}

    async def scenario(flow, vnf):
        return list(flow.graph_names), {g["name"]: g["error"] for g in flow.status()["graphs"] if g["state"] == "failed"}

    order, failed = run(scenario, tmp_path, startup=["user", "source"], graphs={"source": SOURCE, "user": user}, continue_on_graph_error=True)
    assert order == ["source"] and failed == {"user": f"Graph 'source' is not in the flow{NOT_IN_FLOW}"}


def test_an_edge_that_cannot_be_made_is_kept_at_a_start_and_in_a_new_definition(tmp_path, caplog):
    """As a rescue (a plugin's ports changed): the graph runs, the edge waits, the log says so."""
    loose = {**SOURCE, "edges": [*SOURCE["edges"], {"source": "Abs_1.gone", "target": ".out"}]}
    looser = {**loose, "edges": [*loose["edges"], {"source": "Abs_1.gone", "target": ".out"}, {"source": ".in", "target": ".out"}]}

    async def scenario(flow, vnf):
        at_start = [key for key, edge in flow.get_graph("source")._edges.items() if not edge.valid]
        looked_at = await flow.put_graph_definition("source", looser, base_revision=flow.revision_of("source"), validate_only=True)
        put = await flow.put_graph_definition("source", looser, base_revision=flow.revision_of("source"))
        after = [key for key, edge in flow.get_graph("source")._edges.items() if not edge.valid]
        return at_start, looked_at["invalid_edges"], put, after, through_source(flow, -1.0), definition_on_disk(vnf, "source")["edges"]

    at_start, looked_at, put, after, value, on_disk = run(scenario, tmp_path, startup=["source"], graphs={"source": loose})
    assert at_start == after == [("Abs_1.gone", ".out")]
    # Listed once (it is in the definition twice), with the edge no kind of edge is (not kept)
    assert put["state"] == "running" and put["invalid_edges"] == looked_at == [
        {"source": "Abs_1.gone", "target": ".out", "why": "'gone' is not there"},
        {"source": ".in", "target": ".out", "why": "an input of the graph is not joined to an output of it (not kept)"},
    ]
    assert value == 1.0 and on_disk == loose["edges"]
    assert "Abs_1.gone -> .out stored as invalid: 'gone' is not there" in caplog.text
    assert ".in -> .out: an input of the graph" in caplog.text


def test_an_edge_from_an_input_of_the_graph_to_an_output_of_it_is_left_out_of_the_definition(tmp_path):
    passing = {**SOURCE, "edges": [*SOURCE["edges"], {"source": ".in", "target": ".out"}]}

    async def scenario(flow, vnf):
        put = await flow.put_graph_definition("source", passing, base_revision=flow.revision_of("source"))
        return put["invalid_edges"], definition_on_disk(vnf, "source")["edges"], flow.graph_definition("source")["definition"]["edges"]

    listed, on_disk, read_back = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE})
    assert [(e["source"], e["target"]) for e in listed] == [(".in", ".out")]
    assert on_disk == read_back == SOURCE["edges"]


def test_a_graph_that_others_refer_to_is_neither_stopped_nor_given_another_definition(tmp_path):
    async def scenario(flow, vnf):
        revision = flow.revision_of("source")
        with pytest.raises(GraphOperationError) as stop:
            await flow.stop_graph("source")
        with pytest.raises(GraphOperationError) as put:
            await flow.put_graph_definition("source", SOURCE_V2, base_revision=revision)
        # Looking at a definition changes nothing: allowed
        looked_at = await flow.put_graph_definition("source", SOURCE_V2, base_revision=revision, validate_only=True)
        unchanged = (states(flow), flow.revision_of("source") == revision, through(flow, -2.0), definition_on_disk(vnf, "source"))

        # Its referrer stopped, both can be done
        await flow.stop_graph("main")
        await flow.put_graph_definition("source", SOURCE_V2, base_revision=revision)
        await flow.start_graph("main")
        return stop.value, put.value, looked_at, unchanged, through(flow, 3.0)

    stop, put, looked_at, unchanged, value = run(scenario, tmp_path)
    assert (stop.status, stop.details) == (409, ["main"]) and "stop them first" in stop.message
    assert (put.status, put.details) == (409, ["main"])
    assert looked_at["valid"] is True
    assert unchanged == ({"source": ("running", True), "main": ("running", True)}, True, 2.0, SOURCE)
    assert value == -3.0  # main passes through the new source


def test_a_graph_is_not_started_while_a_graph_it_refers_to_does_not_run(tmp_path):
    async def scenario(flow, vnf):
        with pytest.raises(GraphOperationError) as refused:
            await flow.start_graph("main")
        failed = next(g for g in flow.status()["graphs"] if g["name"] == "main")
        await flow.start_graph("source")
        await flow.start_graph("main")
        return refused.value, failed, states(flow), through(flow, -4.0)

    refused, failed, after, value = run(scenario, tmp_path, startup=[])
    assert refused.status == 422 and refused.details == [f"GraphProxy_1: Graph 'source' is not in the flow{NOT_IN_FLOW}"]
    assert (failed["state"], failed["error"]) == ("failed", f"GraphProxy_1: Graph 'source' is not in the flow{NOT_IN_FLOW}")
    assert after == {"main": ("running", False), "source": ("running", False)} and value == 4.0


def test_a_graph_does_not_refer_to_itself_or_in_a_circle(tmp_path):
    to_main = {**SOURCE, "nodes": {**SOURCE["nodes"], "GraphProxy_1": {"type": "GraphProxy", "properties": {"graph_name": "main"}}}}
    to_itself = {**SOURCE, "nodes": {**SOURCE["nodes"], "GraphProxy_1": {"type": "GraphProxy", "properties": {"graph_name": "source"}}}}

    async def scenario(flow, vnf):
        revision = flow.revision_of("source")
        errors = []
        # main runs and refers to source: source referring to main would close a circle
        for definition in (to_itself, to_main):
            with pytest.raises(GraphOperationError) as refused:
                await flow.put_graph_definition("source", definition, base_revision=revision, validate_only=True)
            errors.append(refused.value)
        return errors, through(flow, -5.0)

    errors, value = run(scenario, tmp_path)
    assert [e.status for e in errors] == [422, 422]
    assert "'source' cannot refer to itself" in errors[0].details[0]
    assert "'source' cannot refer to 'main': 'main' refers to 'source'" in errors[1].details[0]
    assert value == 5.0


# -- stop and start -----------------------------------------------------------------------------


def test_stop_and_start_keep_the_startup_list(tmp_path):
    async def scenario(flow, vnf):
        before = through(flow, -2.0)
        await flow.stop_graph("main")
        stopped = states(flow)["main"]
        with pytest.raises(GraphOperationError) as twice:
            await flow.stop_graph("main")
        await flow.start_graph("main")
        with pytest.raises(GraphOperationError) as again:
            await flow.start_graph("main")
        after = through(flow, -3.0)
        return before, stopped, after, twice.value.status, again.value.status, json.loads((vnf / "flow.json").read_text(encoding="utf-8"))

    before, stopped, after, twice, again, listed = run(scenario, tmp_path)
    assert before == 2.0 and after == 3.0
    assert stopped == ("stopped", True)  # still on the list
    assert (twice, again) == (404, 409) and listed == {"graphs": ["source", "main"]}


def test_stopping_a_graph_with_nothing_to_wait_for_is_done_at_once(tmp_path):
    """Within one turn of the event loop: nothing else runs in between."""
    async def scenario(flow, vnf):
        ran: list[str] = []
        asyncio.get_running_loop().call_soon(ran.append, "something else")
        await flow.stop_graph("main")
        at_once = (list(ran), states(flow)["main"][0])
        await asyncio.sleep(0)
        return at_once, ran

    at_once, ran = run(scenario, tmp_path)
    assert at_once == ([], "stopped") and ran == ["something else"]


def test_while_a_graph_ends_the_others_run_and_what_was_asked_for_waits_its_turn(tmp_path):
    async def scenario(flow, vnf):
        loop = asyncio.get_running_loop()
        ticks: list[float] = []

        async def tick():  # a timer of another graph
            while True:
                ticks.append(loop.time())
                await asyncio.sleep(0.01)

        ticking = asyncio.create_task(tick())
        await asyncio.sleep(0.05)
        stop = asyncio.create_task(flow.stop_graph("slow"))
        start = asyncio.create_task(flow.start_graph("slow"))  # asked for while it ends
        await asyncio.sleep(0.1)
        meanwhile = (states(flow)["slow"][0], through_source(flow, -1.0), list(StartRecorder.events))
        await asyncio.gather(stop, start)
        ticking.cancel()
        longest_gap = max(later - earlier for earlier, later in zip(ticks, ticks[1:]))
        return meanwhile, list(StartRecorder.events), states(flow)["slow"][0], longest_gap

    meanwhile, events, state, longest_gap = run(
        scenario, tmp_path, startup=["source", "slow"], graphs={"source": SOURCE, "slow": recorder(S={"end_seconds": 0.4})},
    )
    # While it ends: said so, the other graph runs, and nothing was started yet
    assert meanwhile == ("stopping", 1.0, ["start S", "stop S"])
    assert events == ["start S", "stop S", "ended S", "start S"] and state == "running"
    assert longest_gap < 0.1  # the event loop was never held up for the end


def test_while_a_graph_ends_for_its_new_definition_the_others_run(tmp_path):
    slow = recorder(S={"end_seconds": 0.4})

    async def scenario(flow, vnf):
        putting = asyncio.create_task(flow.put_graph_definition("slow", recorder(S2={}), base_revision=flow.revision_of("slow")))
        await asyncio.sleep(0.1)
        meanwhile = (states(flow)["slow"][0], flow.graph_definition("slow")["state"], through_source(flow, -1.0), list(StartRecorder.events))
        result = await putting
        return meanwhile, result["state"], list(StartRecorder.events)

    meanwhile, state, events = run(scenario, tmp_path, startup=["source", "slow"], graphs={"source": SOURCE, "slow": slow})
    assert meanwhile == ("stopping", "stopping", 1.0, ["start S", "stop S"])
    assert state == "running" and events == ["start S", "stop S", "ended S", "start S2"]


def test_a_graph_that_fails_to_start_has_ended_before_anything_else_starts(tmp_path):
    graphs = {"device": recorder(A={"end_seconds": 0.2}, B={"fail": True}), "other": recorder(O={})}

    async def scenario(flow, vnf):
        failing = asyncio.create_task(flow.start_graph("device"))
        other = asyncio.create_task(flow.start_graph("other"))  # asked for while the first one is still ending
        results = await asyncio.gather(failing, other, return_exceptions=True)
        return results[0], list(StartRecorder.events), states(flow)

    failed, events, after = run(scenario, tmp_path, startup=[], graphs=graphs)
    assert failed.status == 422 and "the device is not there" in failed.details[0]
    assert events == ["start A", "stop A", "stop B", "ended A", "start O"]
    assert after == {"device": ("failed", False), "other": ("running", False)}


def test_an_end_that_fails_is_told_and_the_other_nodes_have_ended(tmp_path):
    stuck = recorder(X={"end_fails": True}, Y={"end_seconds": 0.05})

    async def scenario(flow, vnf):
        with pytest.raises(GraphOperationError) as stop:
            await flow.stop_graph("stuck")
        flow._END_TIMEOUT_SECONDS = 0.05
        with pytest.raises(GraphOperationError) as removed:
            await flow.remove_node("slow", "S")
        return stop.value, list(StartRecorder.events), next(g for g in flow.status()["graphs"] if g["name"] == "stuck"), removed.value

    stop, events, stuck_now, removed = run(
        scenario, tmp_path, startup=["stuck", "slow"], graphs={"stuck": stuck, "slow": recorder(S={"end_seconds": 5.0})},
    )
    assert stop.status == 500 and stop.details == ["the device does not let go"]
    assert "ended Y" in events  # every node was waited for
    assert (stuck_now["state"], stuck_now["operation"]["ok"]) == ("stopped", False)
    assert (removed.status, removed.message, removed.details) == (500, "Node 'S' was removed but has not ended", ["no end within 0.05 s"])


def test_the_end_of_the_flow_takes_its_turn_and_nothing_starts_after_it(tmp_path):
    graphs = {"slow": recorder(S={"end_seconds": 0.3}), "other": recorder(O={})}

    async def scenario(flow, vnf):
        putting = asyncio.create_task(flow.put_graph_definition("slow", recorder(S2={}), base_revision=flow.revision_of("slow")))
        starting = asyncio.create_task(flow.start_graph("other"))
        await asyncio.sleep(0.05)  # the put is under way, the start waits behind it
        await flow.shut_down()
        events = list(StartRecorder.events)
        with pytest.raises(GraphOperationError) as late:
            await flow.start_graph("other")
        await asyncio.sleep(0.4)
        return putting.result()["state"], starting.exception(), events, late.value.status, list(StartRecorder.events)

    put, start_error, events, late, later = run(scenario, tmp_path, startup=["slow"], graphs=graphs)
    # What was asked for before the end was done, in its order, and all of it has ended
    assert put == "running" and start_error is None
    assert events == ["start S", "stop S", "ended S", "start S2", "start O", "stop S2", "stop O"]
    assert late == 503 and later == events  # nothing went on, or started, after the end


def test_a_graph_that_does_not_end_in_time_fails_the_operation_and_nothing_is_started(tmp_path):
    slow = recorder(S={"end_seconds": 5.0})
    quick = recorder(Q={})

    async def scenario(flow, vnf):
        flow._END_TIMEOUT_SECONDS = 0.05
        with pytest.raises(GraphOperationError) as put:
            await flow.put_graph_definition("slow", quick, base_revision=flow.revision_of("slow"))
        after_put = (states(flow)["slow"], definition_on_disk(vnf, "slow"), list(StartRecorder.events))
        await flow.start_graph("other")
        with pytest.raises(GraphOperationError) as stop:
            await flow.stop_graph("other")
        return put.value, after_put, stop.value, next(g for g in flow.status()["graphs"] if g["name"] == "other")

    put, after_put, stop, other = run(
        scenario, tmp_path, startup=["slow"], graphs={"slow": slow, "other": recorder(O={"end_seconds": 5.0})},
    )
    assert put.status == 500 and put.details == ["no end within 0.05 s"]
    assert put.message == "Graph 'slow' was stopped but has not ended; nothing of the new definition was written"
    # Stopped, not replaced: what its nodes held may not be free, so nothing takes it
    # (Q: the new definition was built to see whether it builds, and is discarded)
    assert after_put == (("failed", True), slow, ["start S", "stop S", "stop Q"])
    assert stop.status == 500 and stop.message == "Graph 'other' was stopped but has not ended"
    assert (other["state"], other["operation"]["ok"], other["operation"]["operation"]) == ("stopped", False, "stop")


def test_the_end_of_the_flow_waits_for_each_graph_up_to_the_limit(tmp_path, caplog):
    async def go():
        vnf = write_vnf(tmp_path, ["quick", "slow"], {"quick": recorder(Q={"end_seconds": 0.05}), "slow": recorder(S={"end_seconds": 5.0})})
        flow = make_flow()
        flow._END_TIMEOUT_SECONDS = 0.3
        await flow.load_node_flow_from_path(vnf)
        began = asyncio.get_running_loop().time()
        await flow.shut_down()
        return asyncio.get_running_loop().time() - began, list(StartRecorder.events)

    took, events = asyncio.run(go())
    assert took < 2.0 and "ended Q" in events and "ended S" not in events
    assert "Graph 'slow' did not end within 0.3 s" in caplog.text and "'quick'" not in caplog.text


# -- another definition -------------------------------------------------------------------------


def test_put_replaces_a_running_graph(tmp_path):
    async def scenario(flow, vnf):
        got = flow.graph_definition("source")
        assert got["state"] == "running" and got["definition"]["nodes"] == SOURCE["nodes"]
        result = await flow.put_graph_definition("source", SOURCE_V2, base_revision=got["revision"])
        return got["revision"], result, through_source(flow, 4.0), definition_on_disk(vnf, "source"), flow.status()["graphs"][0]["operation"]

    first, result, value, on_disk, operation = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE})
    assert result["state"] == "running" and result["revision"] != first
    assert value == -4.0
    assert "Negative_1" in on_disk["nodes"] and operation["operation"] == "put" and operation["ok"] is True


def test_put_needs_the_revision_the_definition_was_made_from(tmp_path):
    async def scenario(flow, vnf):
        revision = flow.revision_of("source")
        with pytest.raises(GraphOperationError) as stale:
            await flow.put_graph_definition("source", SOURCE_V2, base_revision="0" * 16)
        with pytest.raises(GraphOperationError) as none:
            await flow.put_graph_definition("source", SOURCE_V2)
        await flow.put_graph_definition("source", SOURCE_V2, base_revision=revision)
        with pytest.raises(GraphOperationError) as old:
            await flow.put_graph_definition("source", SOURCE, base_revision=revision)  # made from what is gone
        return stale.value, none.value.status, old.value.status, revision, through_source(flow, 1.0)

    stale, none, old, revision, value = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE})
    assert (stale.status, none, old) == (409, 409, 409) and stale.details == [revision]
    assert value == -1.0


def test_a_definition_that_does_not_build_changes_nothing(tmp_path):
    """A node that cannot be made, or does not take its properties (an edge that
    cannot be made is kept instead: see above)."""
    unknown = {**SOURCE, "nodes": {"Abs_1": {"type": "NoSuchNode", "properties": {}}}}
    no_target = {**SOURCE, "nodes": {**SOURCE["nodes"], "GraphProxy_1": {"type": "GraphProxy", "properties": {"graph_name": "nowhere"}}}}

    async def scenario(flow, vnf):
        revision = flow.revision_of("source")
        errors = []
        for definition in (unknown, no_target, {"nodes": "not a graph"}):
            with pytest.raises(GraphOperationError) as refused:
                await flow.put_graph_definition("source", definition, base_revision=revision)
            errors.append(refused.value)
        looked_at = await flow.put_graph_definition("source", SOURCE_V2, base_revision=revision, validate_only=True)
        return errors, looked_at, flow.revision_of("source") == revision, through_source(flow, -5.0)

    errors, looked_at, unchanged, value = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE})
    assert [e.status for e in errors] == [422, 422, 422]
    assert "NoSuchNode" in errors[0].details[0]
    assert errors[1].details == [f"GraphProxy_1: Graph 'nowhere' is not in the flow{NOT_IN_FLOW}"]
    assert looked_at["valid"] is True and looked_at["invalid_edges"] == []
    assert unchanged and value == 5.0  # validate_only: nothing was replaced


def test_a_definition_that_is_only_looked_at_takes_nothing_from_a_running_graph(tmp_path):
    """It is built beside the graphs that run: what its target holds reaches its
    nodes when it becomes one of the flow's graphs, not while it is built."""
    watcher = {
        "properties": {}, "inputs": {}, "outputs": {},
        "nodes": {
            "GraphProxy_1": {"type": "GraphProxy", "properties": {"graph_name": "source"}},
            "Seen_1": {"type": "Seen", "properties": {}},
        },
        "edges": [{"source": "GraphProxy_1.out", "target": "Seen_1.in"}],
    }

    async def scenario(flow, vnf):
        through_source(flow, -7.0)  # source holds 7.0 on its output
        answer = await flow.put_graph_definition("watcher", watcher, validate_only=True)
        looked_at = (answer["valid"], list(Seen.values), states(flow))
        await flow.put_graph_definition("watcher", watcher)
        return looked_at, list(Seen.values), list(Seen.had_data_storage)

    looked_at, started, had_data_storage = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE})
    assert looked_at == (True, [], {"source": ("running", True)})  # and nothing was made
    assert started == [7.0]  # once
    assert had_data_storage == [True]  # a graph that is given values has what its nodes work with


def test_a_new_definition_that_does_not_start_is_rolled_back(tmp_path):
    working = recorder(A={})
    failing = recorder(A={}, B={"fail": True})

    async def scenario(flow, vnf):
        StartRecorder.events.clear()
        revision = flow.revision_of("device")
        with pytest.raises(GraphOperationError) as refused:
            await flow.put_graph_definition("device", failing, base_revision=revision)
        return refused.value, list(StartRecorder.events), definition_on_disk(vnf, "device"), states(flow)["device"], flow.status()["graphs"][0]["operation"]

    error, events, on_disk, state, operation = run(scenario, tmp_path, startup=["device"], graphs={"device": working})
    assert error.status == 500 and "the earlier definition runs again" in error.message and "the device is not there" in error.details[0]
    # old stopped, new A started, new stopped again (B never started), old started
    assert events == ["stop A", "start A", "stop A", "stop B", "start A"]
    assert list(on_disk["nodes"]) == ["A"] and state == ("running", True)
    assert operation["ok"] is False and operation["operation"] == "put"


def test_the_new_definition_is_written_after_what_the_old_graph_still_had_to_save(tmp_path):
    async def scenario(flow, vnf):
        old = flow.get_graph("source")
        old.persist.update_properties(old.get_node("Abs_1"))  # a save of the old definition is held back
        await flow.put_graph_definition("source", SOURCE_V2, base_revision=flow.revision_of("source"))
        at_once = definition_on_disk(vnf, "source")
        await asyncio.sleep(old.persist._SAVE_DEBOUNCE_SECONDS + 0.2)
        return at_once, definition_on_disk(vnf, "source")

    at_once, later = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE})
    assert list(at_once["nodes"]) == ["Negative_1"] and later == at_once


def test_a_stop_writes_what_was_still_to_be_written_before_the_nodes_have_ended(tmp_path, monkeypatch):
    write = GraphFiles.write_definition

    def written(self, text):
        write(self, text)
        StartRecorder.events.append("written")

    monkeypatch.setattr(GraphFiles, "write_definition", written)

    async def scenario(flow, vnf):
        graph = flow.get_graph("slow")
        monkeypatch.setattr(graph.persist, "_SAVE_DEBOUNCE_SECONDS", 60.0)  # only the stop writes it
        graph.get_node("S").properties["end_seconds"] = 1.01
        graph.notify_properties_changed(graph.get_node("S"))  # its save is held back
        await flow.stop_graph("slow")
        return list(StartRecorder.events), definition_on_disk(vnf, "slow")["nodes"]["S"]["properties"]["end_seconds"]

    # The node takes a second to end: the save is written meanwhile, not after it
    # (the order of the events, not a moment: a write may be slow on a CI runner)
    events, on_disk = run(scenario, tmp_path, startup=["slow"], graphs={"slow": recorder(S={"end_seconds": 1.0})})
    assert events == ["start S", "stop S", "written", "ended S"] and on_disk == 1.01


def test_a_definition_that_cannot_be_saved_fails_the_stop_and_the_nodes_have_ended(tmp_path, monkeypatch):
    def fails(self, text):
        raise OSError("the disk is full")

    async def scenario(flow, vnf):
        graph = flow.get_graph("slow")
        monkeypatch.setattr(GraphFiles, "write_definition", fails)
        graph.notify_properties_changed(graph.get_node("S"))  # something is still to be written
        with pytest.raises(GraphOperationError) as stop:
            await flow.stop_graph("slow")
        monkeypatch.undo()
        return stop.value, list(StartRecorder.events)

    stop, events = run(scenario, tmp_path, startup=["slow"], graphs={"slow": recorder(S={"end_seconds": 0.05})})
    assert stop.status == 500 and stop.details == ["the disk is full"]
    assert events == ["start S", "stop S", "ended S"]


def test_nothing_is_written_of_a_graph_after_its_end(tmp_path, monkeypatch):
    layout = {"nonoha-editor": {"settings": {"nodes": {"Negative_1": {"x": 1, "y": 2}}}}}
    write = GraphFiles.write_editor_model

    def the_old_layout_is_slow(self, editor_name, model_name, content):
        if "Abs_1" in json.dumps(content):
            time.sleep(0.2)
        write(self, editor_name, model_name, content)

    monkeypatch.setattr(GraphFiles, "write_editor_model", the_old_layout_is_slow)

    async def scenario(flow, vnf):
        old = flow.get_graph("source")
        # A layout of the old graph is being written when the definition is put: it is waited for
        under_way = asyncio.create_task(old.put_editor_model_value("nonoha-editor", "settings", "nodes.Abs_1", {"x": 5, "y": 5}))
        await asyncio.sleep(0.05)
        await flow.put_graph_definition("source", SOURCE_V2, base_revision=flow.revision_of("source"), editor_models=layout)
        await under_way
        # What comes late from the old graph: a node's change, a layout
        old.notify_properties_changed(old.get_node("Abs_1"))
        await old.put_editor_model_value("nonoha-editor", "settings", "nodes.Abs_1", {"x": 9, "y": 9})
        await asyncio.sleep(old.persist._SAVE_DEBOUNCE_SECONDS + 0.2)
        saved = json.loads((vnf / "graphs" / "source.vng" / "editors" / "nonoha-editor" / "models" / "settings.json").read_text(encoding="utf-8"))
        return list(definition_on_disk(vnf, "source")["nodes"]), saved

    nodes, saved = run(scenario, tmp_path, startup=["source"], graphs={"source": SOURCE})
    assert nodes == ["Negative_1"] and saved == layout["nonoha-editor"]["settings"]


def test_a_definitions_files_are_written_off_the_event_loop(tmp_path, monkeypatch):
    loop_thread = threading.current_thread()
    written: list[tuple[str, bool]] = []
    for name in ("write_definition", "write_editor_model"):
        write = getattr(GraphFiles, name)

        def recording(self, *args, _write=write, _name=name):
            written.append((_name, threading.current_thread() is loop_thread))
            return _write(self, *args)

        monkeypatch.setattr(GraphFiles, name, recording)

    async def scenario(flow, vnf):
        await flow.put_graph_definition("extra", SOURCE, editor_models={"nonoha-editor": {"settings": {"nodes": {}}}})

    run(scenario, tmp_path)
    assert written == [("write_definition", False), ("write_editor_model", False)]


def test_a_new_graph_that_does_not_start_leaves_nothing_and_its_layout_goes_back(tmp_path):
    working = recorder(A={})
    failing = recorder(A={"end_seconds": 0.1}, B={"fail": True})
    layout = lambda x: {"nonoha-editor": {"settings": {"nodes": {"A": {"x": x}}}}}  # noqa: E731

    async def scenario(flow, vnf):
        await flow.put_graph_definition("device", working, base_revision=flow.revision_of("device"), editor_models=layout(1))
        StartRecorder.events.clear()
        with pytest.raises(GraphOperationError):
            await flow.put_graph_definition("device", failing, base_revision=flow.revision_of("device"), editor_models=layout(2))
        with pytest.raises(GraphOperationError) as fresh:
            await flow.put_graph_definition("fresh", failing, editor_models=layout(3))
        saved = json.loads((vnf / "graphs" / "device.vng" / "editors" / "nonoha-editor" / "models" / "settings.json").read_text(encoding="utf-8"))
        left = sorted(str(path.relative_to(vnf / "graphs")) for path in (vnf / "graphs").rglob("*") if path.is_file() and "fresh" in str(path))
        return list(StartRecorder.events), saved, fresh.value.status, left, states(flow).get("fresh")

    events, saved, fresh, left, fresh_state = run(scenario, tmp_path, startup=["device"], graphs={"device": working})
    # The new graph has ended (A took a while) before the earlier one is started again
    assert events[:6] == ["stop A", "start A", "stop A", "stop B", "ended A", "start A"]
    assert saved == layout(1)["nonoha-editor"]["settings"]
    assert fresh == 500 and left == [] and fresh_state in (None, ("stopped", False))


def test_put_makes_a_new_graph_with_its_layout_and_the_list_is_changed_on_its_own(tmp_path):
    layout = {"nonoha-editor": {"settings": {"nodes": {"Abs_1": {"type": "BasicEngineNode", "x": 100, "y": 60}}}}}

    async def scenario(flow, vnf):
        await flow.put_graph_definition("extra", SOURCE, editor_models=layout)
        await flow.put_graph_definition("parked", SOURCE, start=False)
        after_put = states(flow)
        listed_then = json.loads((vnf / "flow.json").read_text(encoding="utf-8"))
        await flow.set_startup_graphs(["source", "extra", "main"])
        with pytest.raises(GraphOperationError) as missing:
            await flow.set_startup_graphs(["source", "nowhere"])
        with pytest.raises(GraphOperationError) as bad_name:
            await flow.put_graph_definition("../escape", SOURCE)
        saved = json.loads((vnf / "graphs" / "extra.vng" / "editors" / "nonoha-editor" / "models" / "settings.json").read_text(encoding="utf-8"))
        return after_put, listed_then, states(flow), json.loads((vnf / "flow.json").read_text(encoding="utf-8")), missing.value, bad_name.value.status, saved

    after_put, listed_then, after_list, listed, missing, bad_name, saved = run(scenario, tmp_path)
    assert after_put["extra"] == ("running", False) and after_put["parked"] == ("stopped", False)
    assert listed_then == {"graphs": ["source", "main"]}  # putting a graph does not list it
    assert listed == {"graphs": ["source", "extra", "main"]} and after_list["extra"] == ("running", True)
    assert missing.status == 422 and missing.details == ["nowhere"] and bad_name == 422
    assert saved == layout["nonoha-editor"]["settings"]


def test_what_is_asked_for_is_done_in_the_order_it_was_asked(tmp_path):
    """Also the startup list: a graph that is being given its definition is listed by the next request."""
    async def scenario(flow, vnf):
        put = asyncio.create_task(flow.put_graph_definition("extra", SOURCE))
        listed = asyncio.create_task(flow.set_startup_graphs(["source", "main", "extra"]))
        stopped = asyncio.create_task(flow.stop_graph("extra"))
        await asyncio.gather(put, listed, stopped)
        return states(flow)["extra"], json.loads((vnf / "flow.json").read_text(encoding="utf-8"))

    extra, listed = run(scenario, tmp_path)
    assert extra == ("stopped", True) and listed == {"graphs": ["source", "main", "extra"]}


def test_a_read_only_engine_runs_graphs_but_writes_nothing(tmp_path):
    async def go():
        vnf = write_vnf(tmp_path, ["source", "main"], {"source": SOURCE, "main": MAIN})
        flow = make_flow()
        flow.readonly = True
        await flow.load_node_flow_from_path(vnf)
        revision = flow.revision_of("main")
        await flow.stop_graph("main")
        await flow.start_graph("main")
        assert (await flow.put_graph_definition("main", MAIN, base_revision=revision, validate_only=True))["valid"]
        with pytest.raises(GraphOperationError) as put:
            await flow.put_graph_definition("main", MAIN, base_revision=revision)
        with pytest.raises(GraphOperationError) as listed:
            await flow.set_startup_graphs(["source"])
        value = through(flow, -6.0)
        flow.finalize()
        return put.value.status, listed.value.status, value, json.loads((vnf / "flow.json").read_text(encoding="utf-8"))

    put, listed, value, flow_json = asyncio.run(go())
    assert (put, listed) == (403, 403) and value == 6.0 and flow_json == {"graphs": ["source", "main"]}


def test_status_callbacks_hear_every_operation_when_it_is_done(tmp_path):
    async def scenario(flow, vnf):
        heard = []
        flow.subscribe_status(1, lambda: heard.append(states(flow)["slow"][0]))
        await flow.stop_graph("slow")  # its end takes a while: told once, when it has ended
        await flow.start_graph("slow")
        await flow.set_startup_graphs(["slow"])
        flow.unsubscribe_status(1)
        await flow.stop_graph("slow")
        return heard

    heard = run(scenario, tmp_path, startup=["slow"], graphs={"slow": recorder(S={"end_seconds": 0.05})})
    assert heard == ["stopped", "running", "running"]


def test_the_new_graph_starts_when_what_the_old_one_held_is_free(tmp_path):
    """A child process that holds a port: the next one takes the port, so the
    old child has left by the time the new graph starts."""
    import sys

    from nonoha_engine.node_flow.nodes.process_nodes import ProcessNode
    from test_process_node import _HOLDS_A_PORT, _free_port

    script = tmp_path / "child.py"
    script.write_text(_HOLDS_A_PORT, encoding="utf-8")
    holder = {
        "properties": {}, "inputs": {}, "outputs": {},
        "nodes": {
            "Loaded": {"type": "GraphLoaded", "properties": {}},
            "Child": {"type": "Process", "properties": {"command": sys.executable, "arguments": f"{script} {_free_port()}"}},
        },
        "edges": [{"source": "Loaded.loaded", "target": "Child.start"}],
    }

    async def go():
        vnf = write_vnf(tmp_path, ["holder"], {"holder": holder})
        flow = make_flow()
        flow.node_registry.register_node("Process", ProcessNode)
        said: list[str] = []

        async def until_said(count: int):
            for _ in range(300):
                if len(said) >= count:
                    return
                await asyncio.sleep(0.05)

        def listen():
            flow.get_graph("holder").get_node("Child").outputs["stdout"].subscribe(1, lambda v: said.append(str(v[0][0])))

        try:
            await flow.load_node_flow_from_path(vnf)
            listen()
            await until_said(1)
            for count in (2, 3):  # the same definition again: stopped, then started
                await flow.put_graph_definition("holder", holder, base_revision=flow.revision_of("holder"))
                listen()
                await until_said(count)
            return said
        finally:
            flow.finalize()
            await flow.wait_finalized()

    assert asyncio.run(go()) == ["bound", "bound", "bound"]


# -- one node of a running graph -----------------------------------------------------------------


def test_a_node_that_does_not_take_its_properties_is_not_kept(tmp_path):
    async def scenario(flow, vnf):
        main = flow.get_graph("main")
        with pytest.raises(GraphOperationError) as refused:
            await flow.add_node("main", "GraphProxy", None, {"graph_name": "nowhere"})
        with pytest.raises(GraphOperationError) as no_type:
            await flow.add_node("main", "NoSuchNode", None, None)
        with pytest.raises(GraphOperationError) as no_graph:
            await flow.add_node("nowhere", "Abs", None, None)
        nodes = list(main.nodes)
        added = await flow.add_node("main", "GraphProxy", None, {"graph_name": "source"})
        taken = await flow.add_node("main", "Abs", added.name, None)  # the name is taken: another one
        await main.persist.wait_saved()
        return refused.value, no_type.value, no_graph.value, nodes, added.name, taken.name, list(definition_on_disk(vnf, "main")["nodes"])

    refused, no_type, no_graph, nodes, added, taken, on_disk = run(scenario, tmp_path)
    assert refused.status == 400 and "Graph 'nowhere' is not in the flow" in refused.message
    assert (no_type.status, no_type.message) == (404, "Node type not found")
    assert (no_graph.status, no_graph.message) == (404, "Graph not found")
    assert nodes == ["GraphProxy_1"]
    # (A name's number is not given twice, as after any node that was removed)
    assert (added, taken) == ("GraphProxy_3", "GraphProxy_3_4") and on_disk == ["GraphProxy_1", "GraphProxy_3", "GraphProxy_3_4"]


def test_removing_a_node_waits_until_it_has_ended(tmp_path):
    async def scenario(flow, vnf):
        removing = asyncio.create_task(flow.remove_node("device", "S"))
        adding = asyncio.create_task(flow.add_node("device", "StartRecorder", "T", None))  # asked for while S ends
        await asyncio.gather(removing, adding)
        events = list(StartRecorder.events)
        with pytest.raises(GraphOperationError) as gone:
            await flow.remove_node("device", "S")
        await flow.stop_graph("device")
        with pytest.raises(GraphOperationError) as stopped:
            await flow.remove_node("device", "T")
        return events, gone.value, stopped.value

    events, gone, stopped = run(scenario, tmp_path, startup=["device"], graphs={"device": recorder(S={"end_seconds": 0.1})})
    assert events == ["start S", "stop S", "ended S", "start T"]
    assert (gone.status, gone.message) == (404, "Node not found")
    assert (stopped.status, stopped.message) == (404, "Graph not found")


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

        # main refers to source: source is neither stopped nor replaced while main runs
        status, refused = call(port, "POST", "/graphs/source/stop")
        assert status == 409 and refused["detail"]["details"] == ["main"]
        status, refused = call(port, "PUT", "/graphs/source/definition", {"definition": SOURCE_V2, "base_revision": got["revision"]})
        assert status == 409 and refused["detail"]["details"] == ["main"]
        status, flow = call(port, "POST", "/graphs/main/stop")
        assert status == 200 and {g["name"]: g["state"] for g in flow["graphs"]}["main"] == "stopped"
        assert call(port, "POST", "/graphs/main/stop")[0] == 404
        assert call(port, "GET", "/graphs")[1] == ["source"]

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

        status, flow = call(port, "POST", "/graphs/main/start")
        assert status == 200 and call(port, "POST", "/graphs/main/start")[0] == 409

        # One node of a running graph: not kept when it does not take its properties
        status, refused = call(port, "POST", "/graphs/main/nodes", {"type": "GraphProxy", "properties": {"graph_name": "nowhere"}})
        assert status == 400 and "Graph 'nowhere' is not in the flow" in refused["detail"]
        assert call(port, "GET", "/graphs/main/nodes")[1] == ["GraphProxy_1"]
        status, added = call(port, "POST", "/graphs/main/nodes", {"type": "Abs"})
        assert status == 200 and call(port, "GET", "/graphs/main/nodes")[1] == ["GraphProxy_1", added["name"]]
        assert call(port, "DELETE", f"/graphs/main/nodes/{added['name']}")[0] == 200
        assert call(port, "DELETE", f"/graphs/main/nodes/{added['name']}") == (404, {"detail": "Node not found"})
        assert call(port, "POST", "/graphs/nowhere/nodes", {"type": "Abs"}) == (404, {"detail": "Graph not found"})

        status, flow = call(port, "PUT", "/flow/startup", {"graphs": ["source"]})
        assert status == 200 and {g["name"]: g["startup"] for g in flow["graphs"]} == {"main": False, "source": True}
        assert json.loads((tmp_path / "test.vnf" / "flow.json").read_text(encoding="utf-8")) == {"graphs": ["source"]}
        assert call(port, "PUT", "/flow/startup", {"graphs": ["nowhere"]})[0] == 422
    finally:
        stop()
