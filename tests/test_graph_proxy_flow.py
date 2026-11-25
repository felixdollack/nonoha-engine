"""GraphProxy resolution through NodeFlow (.vnf loading)."""

import asyncio
import json
import pathlib
import tempfile

import numpy as np

import nonoha_core.nodes
from nonoha_core.node_registry import NodeRegistry

from nonoha_engine.node_flow.node_flow import NodeFlow


# source: graph input "in" -> Abs -> graph output "out"
SOURCE_GRAPH = {
    "properties": {},
    "nodes": {"Abs_1": {"type": "Abs", "properties": {}}},
    "inputs": {"in": {"types": ["f32"]}},
    "outputs": {"out": {"types": ["f32"]}},
    "edges": [
        {"source": ".in", "target": "Abs_1.value"},
        {"source": "Abs_1.value", "target": ".out"},
    ],
}

# main: graph input "x" -> GraphProxy(source) -> graph output "y"
MAIN_GRAPH = {
    "properties": {},
    "nodes": {
        "GraphProxy_1": {
            "type": "GraphProxy",
            "properties": {"graph_name": "source"},
        }
    },
    "inputs": {"x": {"types": ["f32"]}},
    "outputs": {"y": {"types": ["f32"]}},
    "edges": [
        {"source": ".x", "target": "GraphProxy_1.in"},
        {"source": "GraphProxy_1.out", "target": ".y"},
    ],
}


def _write_vnf(root: pathlib.Path, graph_order: list[str]) -> pathlib.Path:
    vnf = root / "test.vnf"
    (vnf / "graphs").mkdir(parents=True)
    (vnf / "flow.json").write_text(json.dumps({"graphs": graph_order}), encoding="utf-8")
    for name, model in [("source", SOURCE_GRAPH), ("main", MAIN_GRAPH)]:
        graph_dir = vnf / "graphs" / f"{name}.vng"
        graph_dir.mkdir()
        (graph_dir / "graph.json").write_text(json.dumps(model), encoding="utf-8")
    return vnf


def _make_flow() -> NodeFlow:
    registry = NodeRegistry()
    nonoha_core.nodes.register_nodes(registry)
    return NodeFlow(registry)


def test_proxy_binds_and_forwards_through_vnf():
    async def _test():
        with tempfile.TemporaryDirectory() as tmp:
            vnf = _write_vnf(pathlib.Path(tmp), ["source", "main"])
            flow = _make_flow()
            await flow.load_node_flow_from_path(vnf)

            main = flow.get_graph("main")
            assert main is not None
            assert main.parent_flow is flow

            proxy = main.get_node("GraphProxy_1")
            assert set(proxy.inputs.keys()) == {"@graph_name", "in"}
            assert set(proxy.outputs.keys()) == {"out"}

            received: list[list] = []
            main.outputs["y"].subscribe(1, lambda values: received.append(values))
            main.inputs["x"].dispatch([np.array([-1.5], dtype=np.float32)])

            assert received, "value did not flow through the proxy"
            np.testing.assert_array_equal(
                received[-1][0], np.array([1.5], dtype=np.float32)
            )

            flow.finalize()

    asyncio.run(_test())


def test_proxy_binds_when_its_target_loads_later():
    async def _test():
        with tempfile.TemporaryDirectory() as tmp:
            # main is listed first: "source" is not there yet when the proxy is made.
            # The proxy binds when "source" is added, and its edges are made then.
            vnf = _write_vnf(pathlib.Path(tmp), ["main", "source"])
            flow = _make_flow()
            await flow.load_node_flow_from_path(vnf)

            main = flow.get_graph("main")
            assert main is not None
            proxy = main.get_node("GraphProxy_1")
            assert set(proxy.inputs.keys()) == {"@graph_name", "in"}
            assert set(proxy.outputs.keys()) == {"out"}

            received: list[list] = []
            main.outputs["y"].subscribe(1, lambda values: received.append(values))
            main.inputs["x"].dispatch([np.array([-2.5], dtype=np.float32)])
            np.testing.assert_array_equal(received[-1][0], np.array([2.5], dtype=np.float32))

            flow.finalize()

    asyncio.run(_test())


def test_the_target_gets_the_latest_value_sent_before_it_was_there():
    async def _test():
        with tempfile.TemporaryDirectory() as tmp:
            # Only main runs: the proxy has no target, no ports, and its edges wait
            vnf = _write_vnf(pathlib.Path(tmp), ["main"])
            flow = _make_flow()
            await flow.load_node_flow_from_path(vnf)
            main = flow.get_graph("main")
            received: list[list] = []
            main.outputs["y"].subscribe(1, lambda values: received.append(values))
            main.inputs["x"].dispatch([np.array([-3.0], dtype=np.float32)])
            assert received == []

            # The target starts: it gets the value that was sent before it was there
            flow.start_graph("source")
            np.testing.assert_array_equal(received[-1][0], np.array([3.0], dtype=np.float32))

            # Stopped and started again: it gets the latest value again
            flow.stop_graph("source")
            main.inputs["x"].dispatch([np.array([-4.0], dtype=np.float32)])
            flow.start_graph("source")
            np.testing.assert_array_equal(received[-1][0], np.array([4.0], dtype=np.float32))

            flow.finalize()

    asyncio.run(_test())
