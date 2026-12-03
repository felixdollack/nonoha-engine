"""GraphControl (a node asks the flow for operations) and the data file nodes."""

import asyncio
import json
import pathlib
import time

import numpy as np

import nonoha_core.nodes
from nonoha_core.node_registry import NodeRegistry

from nonoha_engine.node_flow.node_flow import NodeFlow
from nonoha_engine.node_flow.nodes import data_nodes, flow_nodes

from test_graph_control import SOURCE, SOURCE_V2, write_vnf

# control: its GraphControl node, with every input and output on the graph
CONTROL = {
    "properties": {},
    "nodes": {"Control": {"type": "GraphControl", "properties": {}}},
    "inputs": {name: {"types": ["str"]} for name in ("get", "put", "start", "stop", "startup")},
    "outputs": {"flow": {"types": ["str"]}, "result": {"types": ["str"]}, "definition": {"types": ["str"]}},
    "edges": [
        *({"source": f".{name}", "target": f"Control.{name}"} for name in ("get", "put", "start", "stop", "startup")),
        {"source": "Control.flow", "target": ".flow"},
        {"source": "Control.definition", "target": ".definition"},
        {"source": "Control.result", "target": ".result"},
    ],
}
FILES = {
    "properties": {},
    "nodes": {
        "Write": {"type": "DataFileWrite", "properties": {"folder": "notes", "mode": "replace"}},
        "Log": {"type": "DataFileWrite", "properties": {"folder": "notes", "mode": "append"}},
        "Read": {"type": "DataFileRead", "properties": {"folder": "notes", "max_bytes": 20}},
    },
    "inputs": {name: {"types": ["str"]} for name in ("path", "text", "line", "read")},
    "outputs": {name: {"types": ["str"]} for name in ("written", "content", "error")},
    "edges": [
        {"source": ".path", "target": "Write.path"}, {"source": ".text", "target": "Write.text"},
        {"source": ".path", "target": "Log.path"}, {"source": ".line", "target": "Log.text"},
        {"source": ".read", "target": "Read.path"},
        {"source": "Write.written", "target": ".written"}, {"source": "Log.written", "target": ".written"},
        {"source": "Read.text", "target": ".content"},
        {"source": "Write.error", "target": ".error"}, {"source": "Log.error", "target": ".error"}, {"source": "Read.error", "target": ".error"},
    ],
}


def text(value):
    return [np.array([value if isinstance(value, str) else json.dumps(value)])]


def make_flow() -> NodeFlow:
    registry = NodeRegistry()
    nonoha_core.nodes.register_nodes(registry)
    registry.register_node("GraphControl", flow_nodes.GraphControlNode)
    registry.register_node("DataFileWrite", data_nodes.DataFileWriteNode)
    registry.register_node("DataFileRead", data_nodes.DataFileReadNode)
    return NodeFlow(registry)


def collect(graph, port):
    got = []
    graph.outputs[port].subscribe(id(got), lambda values: got.append(json.loads(str(values[0][0])) if port in ("flow", "result", "definition") else str(values[0][0])))
    return got


async def until(condition):
    """Wait for what a GraphControl node asked for: its operations are done in the flow's turn."""
    deadline = time.monotonic() + 10.0
    while not condition():
        assert time.monotonic() < deadline, "what was asked for did not end"
        await asyncio.sleep(0.01)


def test_a_node_asks_the_flow_and_hears_what_became_of_it(tmp_path):
    async def go():
        vnf = write_vnf(tmp_path, ["control", "source"], {"control": CONTROL, "source": SOURCE})
        flow = make_flow()
        await flow.load_node_flow_from_path(vnf)
        control = flow.get_graph("control")
        flows, results = collect(control, "flow"), collect(control, "result")
        send = lambda port, value: control.inputs[port].dispatch(text(value))  # noqa: E731

        definitions = []
        control.outputs["definition"].subscribe(7, lambda values: definitions.append(json.loads(str(values[0][0]))))
        send("get", {"graph": "source", "id": "g1"})
        assert definitions[0]["id"] == "g1" and definitions[0]["definition"]["nodes"] == SOURCE["nodes"]
        assert definitions[0]["revision"] == flow.revision_of("source")
        send("get", "nowhere")
        assert results.pop() == {"id": "", "operation": "get", "graph": "nowhere", "ok": False, "status": 404, "error": "No definition of graph 'nowhere'", "details": []}

        send("stop", "source")
        assert flow.get_graph("source") is not None  # not inside the dispatch that asked
        await until(lambda: len(results) == 1)
        assert flow.get_graph("source") is None
        send("start", {"graph": "source", "id": "r2"})
        send("start", {"graph": "source", "id": "r3"})  # already running by then
        send("put", {"graph": "source", "definition": SOURCE_V2, "base_revision": flow.revision_of("source"), "id": "r4"})
        send("put", {"graph": "source", "definition": {**SOURCE, "nodes": {"X": {"type": "NoSuchNode", "properties": {}}}}, "id": "r5"})
        send("startup", {"graphs": ["control"], "id": "r6"})
        send("startup", "not a list")
        await until(lambda: len(results) == 7)
        listed = json.loads((vnf / "flow.json").read_text(encoding="utf-8"))
        nodes = list(flow.get_graph("source").nodes)
        flow.finalize()
        return flows, results, listed, nodes

    flows, results, listed, nodes = asyncio.run(go())
    assert [(r["id"], r["operation"], r["ok"], r["status"]) for r in results] == [
        ("", "stop", True, 200), ("r2", "start", True, 200), ("r3", "start", False, 409),
        ("r4", "put", True, 200), ("r5", "put", False, 409), ("r6", "startup", True, 200), ("", "startup", False, 422),
    ]
    assert results[3]["state"] == "running" and nodes == ["Negative_1"] and listed == {"graphs": ["control"]}
    # 'flow' follows every change of state
    assert [{g["name"]: g["state"] for g in f["graphs"]}["source"] for f in flows][:3] == ["stopped", "running", "running"]
    assert {g["name"]: g["startup"] for g in flows[-1]["graphs"]} == {"control": True, "source": False}


def test_a_node_may_replace_its_own_graph(tmp_path):
    async def go():
        vnf = write_vnf(tmp_path, ["control"], {"control": CONTROL})
        flow = make_flow()
        await flow.load_node_flow_from_path(vnf)
        first = flow.get_graph("control")
        said_by_the_old_one = []
        first.get_node("Control").outputs["result"].subscribe(7, lambda values: said_by_the_old_one.append(str(values[0][0])))
        renamed = json.loads(json.dumps(CONTROL).replace('"Control"', '"Control2"').replace("Control.", "Control2."))
        first.inputs["put"].dispatch(text({"graph": "control", "definition": renamed, "base_revision": flow.revision_of("control"), "id": "self"}))
        await until(lambda: flow.get_graph("control") not in (None, first))
        second = flow.get_graph("control")
        # The new graph's node says what became of the operation when it starts
        told = json.loads(str(second.outputs["flow"].current_values[0][0]))
        await asyncio.sleep(0.05)
        flow.finalize()
        return first is not second, list(second.nodes), told["graphs"][0]["operation"], said_by_the_old_one

    replaced, nodes, operation, said_by_the_old_one = asyncio.run(go())
    assert replaced and nodes == ["Control2"]
    assert said_by_the_old_one == []  # the node that asked is gone: the flow's state holds the outcome
    assert operation["operation"] == "put" and operation["ok"] is True


def test_data_files_are_written_and_read_inside_the_nodes_folder(tmp_path):
    async def go():
        vnf = write_vnf(tmp_path, ["files"], {"files": FILES})
        flow = make_flow()
        await flow.load_node_flow_from_path(vnf)
        graph = flow.get_graph("files")
        written, content, errors = collect(graph, "written"), collect(graph, "content"), collect(graph, "error")
        send = lambda port, value: graph.inputs[port].dispatch(text(value))  # noqa: E731

        async def wait(condition):
            for _ in range(200):
                if condition():
                    return
                await asyncio.sleep(0.01)
            raise AssertionError("timed out")

        send("path", "day/one.md")
        send("text", "# One\n")
        send("text", "# One, again\n")
        await wait(lambda: len(written) == 2)  # one node's writes keep their order; two nodes are not ordered
        send("line", "a line\n")
        await wait(lambda: len(written) == 3)
        send("read", "day/one.md")
        await wait(lambda: content)
        send("read", "missing.md")
        send("read", "../graph.json")
        send("path", "../../escape.md")
        send("text", "nope")
        (vnf / "graphs" / "files.vng" / "data" / "notes" / "big.md").write_text("x" * 50, encoding="utf-8")
        send("read", "big.md")
        await wait(lambda: len(errors) == 4)
        flow.finalize()
        # The bytes as written: the texts as they came, on every OS (no "\r\n" on Windows)
        return written, content, errors, (vnf / "graphs" / "files.vng" / "data" / "notes" / "day" / "one.md").read_bytes().decode("utf-8")

    written, content, errors, on_disk = asyncio.run(go())
    assert written == ["notes/day/one.md"] * 3  # in the order they were asked for
    assert on_disk == "# One, again\na line\n" and content == [on_disk]
    # An OS error's type, then the OS's own words (Windows: "The system cannot find the file specified")
    assert sorted("FileNotFoundError" if e.startswith("FileNotFoundError: ") else e for e in errors) == sorted([
        "FileNotFoundError", "Invalid path", "Invalid path",
        "OSError: the file is larger than 20 bytes",
    ])
    assert not (tmp_path / "escape.md").exists() and not (tmp_path / "test.vnf" / "escape.md").exists()


def test_a_node_loaded_before_other_graphs_hears_the_state_after_the_start(tmp_path):
    async def go():
        vnf = write_vnf(tmp_path, ["control", "source"], {"control": CONTROL, "source": SOURCE})
        flow = make_flow()
        await flow.load_node_flow_from_path(vnf)
        control = flow.get_graph("control")
        told = json.loads(str(control.outputs["flow"].current_values[0][0]))
        flow.finalize()
        return told

    told = asyncio.run(go())
    # Not the state it saw when it was activated ('source' still to come, loading true)
    assert told["loading"] is False and {g["name"]: g["state"] for g in told["graphs"]} == {"control": "running", "source": "running"}
