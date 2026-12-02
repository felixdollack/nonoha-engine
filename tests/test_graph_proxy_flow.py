"""GraphProxy and its target through NodeFlow (.vnf loading)."""

import asyncio
import copy
import json
import pathlib
import tempfile

import numpy as np
import pytest

import nonoha_core.nodes
from nonoha_core.data_type import name_to_port_value_type
from nonoha_core.node_registry import NodeRegistry
from nonoha_core.port import StaticTypeInputPort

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


def _write_vnf(root: pathlib.Path, graph_order: list[str], main_model: dict = MAIN_GRAPH) -> pathlib.Path:
    vnf = root / "test.vnf"
    (vnf / "graphs").mkdir(parents=True)
    (vnf / "flow.json").write_text(json.dumps({"graphs": graph_order}), encoding="utf-8")
    for name, model in [("source", SOURCE_GRAPH), ("main", main_model)]:
        graph_dir = vnf / "graphs" / f"{name}.vng"
        graph_dir.mkdir()
        (graph_dir / "graph.json").write_text(json.dumps(model), encoding="utf-8")
    return vnf


def _make_flow() -> NodeFlow:
    registry = NodeRegistry()
    nonoha_core.nodes.register_nodes(registry)
    return NodeFlow(registry)


def test_a_proxy_passes_values_through_its_target():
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


def test_a_graph_listed_before_its_target_does_not_load():
    """The list is loaded in its order: main refers to "source", listed after it."""
    async def _test(**load):
        with tempfile.TemporaryDirectory() as tmp:
            vnf = _write_vnf(pathlib.Path(tmp), ["main", "source"])
            flow = _make_flow()
            try:
                await flow.load_node_flow_from_path(vnf, **load)
                return list(flow.graph_names), flow.status()["graphs"]
            finally:
                flow.finalize()

    with pytest.raises(RuntimeError, match="Failed to load graph 'main'") as stopped:
        asyncio.run(_test())
    assert "GraphProxy_1: Graph 'source' is not in the flow" in str(stopped.value.__cause__)

    running, (main, source) = asyncio.run(_test(continue_on_graph_error=True))
    assert running == ["source"]
    assert (main["name"], main["state"]) == ("main", "failed")
    assert "GraphProxy_1: Graph 'source' is not in the flow" in main["error"]
    assert (source["name"], source["state"]) == ("source", "running")


def test_a_graph_does_not_load_while_its_target_does_not_run():
    async def _test(**load):
        with tempfile.TemporaryDirectory() as tmp:
            vnf = _write_vnf(pathlib.Path(tmp), ["main"])  # "source" is not listed
            flow = _make_flow()
            try:
                await flow.load_node_flow_from_path(vnf, **load)
                return flow.status()["graphs"]
            finally:
                flow.finalize()

    with pytest.raises(RuntimeError, match="Failed to load graph 'main'") as stopped:
        asyncio.run(_test())
    assert "GraphProxy_1: Graph 'source' is not in the flow" in str(stopped.value.__cause__)

    main, source = asyncio.run(_test(continue_on_graph_error=True))
    assert (main["name"], main["state"]) == ("main", "failed")
    assert "GraphProxy_1: Graph 'source' is not in the flow" in main["error"]
    assert (source["name"], source["state"]) == ("source", "stopped")


def test_what_is_done_to_the_target_does_not_rewrite_the_graph_that_refers_to_it():
    """The target's port goes and comes back (edited while it runs): main's
    edges and what it stores for the proxy's port stay, and apply again."""
    main_model = copy.deepcopy(MAIN_GRAPH)
    main_model["nodes"]["GraphProxy_1"]["inputs"] = {"in": {"dispatch_flags": [True]}}

    async def _test():
        with tempfile.TemporaryDirectory() as tmp:
            vnf = _write_vnf(pathlib.Path(tmp), ["source", "main"], main_model)
            flow = _make_flow()
            await flow.load_node_flow_from_path(vnf)
            try:
                source, main = flow.get_graph("source"), flow.get_graph("main")
                proxy = main.get_node("GraphProxy_1")
                assert proxy.inputs["in"].dispatch_flags == [True]

                source.remove_input_port("in")
                assert "in" not in proxy.inputs
                main.notify_node_updated(proxy)  # main's definition is written for another reason
                await main.persist.save()
                on_disk = json.loads((vnf / "graphs" / "main.vng" / "graph.json").read_text(encoding="utf-8"))
                assert on_disk["edges"] == main_model["edges"]
                assert on_disk["nodes"]["GraphProxy_1"]["inputs"] == {"in": {"dispatch_flags": [True]}}

                source.add_input_port(StaticTypeInputPort("in", [name_to_port_value_type("f32")]))
                source.connect_input_to_node("in", "Abs_1", "value")
                assert proxy.inputs["in"].dispatch_flags == [True]
                received: list[list] = []
                main.outputs["y"].subscribe(1, lambda values: received.append(values))
                main.inputs["x"].dispatch([np.array([-6.0], dtype=np.float32)])
                np.testing.assert_array_equal(received[-1][0], np.array([6.0], dtype=np.float32))

                # Started again from what is on disk: the same
                await flow.stop_graph("main")
                await flow.start_graph("main")
                assert flow.get_graph("main").get_node("GraphProxy_1").inputs["in"].dispatch_flags == [True]
            finally:
                flow.finalize()
                await flow.wait_finalized()

    asyncio.run(_test())


def test_flags_stored_for_a_port_the_target_lacks_at_a_start_wait_for_it():
    main_model = copy.deepcopy(MAIN_GRAPH)
    main_model["nodes"]["GraphProxy_1"]["inputs"] = {"extra": {"dispatch_flags": [True]}}

    async def _test():
        with tempfile.TemporaryDirectory() as tmp:
            vnf = _write_vnf(pathlib.Path(tmp), ["source", "main"], main_model)
            flow = _make_flow()
            await flow.load_node_flow_from_path(vnf)
            try:
                source, main = flow.get_graph("source"), flow.get_graph("main")
                proxy = main.get_node("GraphProxy_1")
                assert "extra" not in proxy.inputs
                main.notify_node_updated(proxy)  # main's definition is written meanwhile
                await main.persist.save()
                on_disk = json.loads((vnf / "graphs" / "main.vng" / "graph.json").read_text(encoding="utf-8"))
                assert on_disk["nodes"]["GraphProxy_1"]["inputs"] == {"extra": {"dispatch_flags": [True]}}

                source.add_input_port(StaticTypeInputPort("extra", [name_to_port_value_type("f32")]))
                assert proxy.inputs["extra"].dispatch_flags == [True]
            finally:
                await flow.shut_down()

    asyncio.run(_test())

