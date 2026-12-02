"""GraphControl: a node that starts, stops and replaces graphs of its flow.

The operations are the flow's (NodeFlow): the node only asks for them, the
same as a client of the HTTP API does. An operation asked for inside a
dispatch runs after that dispatch has ended, in the flow's turn (the flow
does one at a time, and stopping waits until the graph has ended), so a
node can ask for its own graph to be replaced or stopped; what became of
the operation is in the flow's state (each graph's last operation), which
the node of the new graph sends when it starts. What one node asks for is
done, and answered on 'result', in the order it asked.

A node of a visible graph does not reach inside a hidden one (docs:
"Access"): it does not read, give, start or stop a hidden graph's
definition, and its 'flow' leaves out what hidden graphs report (errors
and operations name nodes).
"""

from __future__ import annotations

import asyncio
import json
import logging

import numpy as np

from nonoha_core.data_type import DataType, PortValueType
from nonoha_core.node import BaseNode, NodeDoc
from nonoha_core.port import PortValue, StaticTypeInputPort, StaticTypeOutputPort

from ..node_flow import GraphOperationError

logger = logging.getLogger(__name__)

STR = PortValueType(DataType.String)
ANY = PortValueType(DataType.Any)

_RUNNING: set[asyncio.Task] = set()  # operations under way (a task needs someone to hold it)


def _text(value) -> list:
    return [np.array([json.dumps(value, ensure_ascii=False)])]


def _request(values: list[PortValue], key: str) -> dict | None:
    """A request from a port value: a JSON object, or plain text taken as ``key``."""
    raw = str(values[0][-1])
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = raw
    if isinstance(parsed, dict):
        return parsed
    if isinstance(parsed, (str, list)) and parsed:
        return {key: parsed}
    return None


class GraphControlNode(BaseNode):
    """Start, stop and replace graphs of the flow while the engine runs."""

    @classmethod
    def describe(cls, properties=None):
        return NodeDoc(
            description=(
                "Asks the flow to give a graph a definition, to start or stop a graph, or to "
                "replace the list of graphs loaded when the engine starts. A definition is "
                "validated before anything changes; one that does not start is rolled back. "
                "'result' reports each request when it is done, in the order of the requests; "
                "'flow' is the state of every graph and is sent again after each operation. A "
                "request runs after the dispatch that made it, so the node's own graph may be "
                "the one that is replaced. A graph that running graphs refer to is neither "
                "stopped nor given another definition (409)."
            ),
            category="Graph",
            inputs={
                "get": "A graph name, or JSON {graph, id?}: send that graph's definition on 'definition'",
                "put": "JSON {graph, definition, base_revision?, editor_models?, validate_only?, start?, id?}",
                "start": "A graph name, or JSON {graph, id?}",
                "stop": "A graph name, or JSON {graph, id?}",
                "startup": "The startup list: JSON {graphs: [names], id?} or [names]",
                "refresh": "Any value: send 'flow' again",
            },
            outputs={
                "flow": "JSON {readonly, loading (the startup list is still being loaded), graphs: [{name, state: running|stopping (its end is waited for)|stopped|failed, startup, error, operation}]}",
                "definition": "The answer to 'get': JSON {id, name, state, revision, definition}",
                "result": "JSON {id, operation, graph, ok, status, error?, details?, state?, revision?, invalid_edges? (put: [{source, target, why}], the edges that could not be made, kept as invalid edges)}",
            },
        )

    def __init__(self, name: str):
        super().__init__(name, "GraphControl")
        for port_name, vtype, callback in (
            ("get", STR, lambda values: self._get(_request(values, "graph"))),
            ("put", STR, lambda values: self._ask("put", _request(values, "graph"))),
            ("start", STR, lambda values: self._ask("start", _request(values, "graph"))),
            ("stop", STR, lambda values: self._ask("stop", _request(values, "graph"))),
            ("startup", STR, lambda values: self._ask("startup", _request(values, "graphs"))),
            ("refresh", ANY, lambda values: self._send_flow()),
        ):
            port = StaticTypeInputPort(port_name, [vtype])
            port.subscribe(id(self), callback)
            self.inputs[port_name] = port
        self._out_flow = StaticTypeOutputPort("flow", [STR])
        self._out_result = StaticTypeOutputPort("result", [STR])
        self._out_definition = StaticTypeOutputPort("definition", [STR])
        self.outputs["flow"] = self._out_flow
        self.outputs["definition"] = self._out_definition
        self.outputs["result"] = self._out_result
        self._loop: asyncio.AbstractEventLoop | None = None
        self._flow = None
        self._turn = asyncio.Lock()  # this node's requests: one at a time, in the order asked

    def _node_flow(self):
        graph = self.parent_graph
        flow = graph.parent_flow if graph is not None else None
        return flow if hasattr(flow, "put_graph_definition") else None

    def activate(self):
        self._loop = asyncio.get_running_loop()
        self._flow = self._node_flow()
        if self._flow is not None:
            self._flow.subscribe_status(id(self), self._on_status)
            self._send_flow()  # with each graph's last operation: the loader commits it

    def finalize(self):
        if self._flow is not None:
            self._flow.unsubscribe_status(id(self))
            self._flow = None
        self._loop = None

    def _in_hidden_graph(self) -> bool:
        graph = self.parent_graph
        return graph is not None and self._flow.is_hidden(graph.name)

    def _require_reach(self, graph_name: str):
        if not self._in_hidden_graph() and self._flow.is_hidden(graph_name):
            raise GraphOperationError(403, f"Graph {graph_name!r} is hidden: a node of a visible graph does not reach inside it")

    def _send_flow(self):
        if self._flow is None:
            return
        status = self._flow.status()
        if not self._in_hidden_graph():
            status["graphs"] = [
                {**g, "error": None, "operation": None} if self._flow.is_hidden(g["name"]) else g
                for g in status["graphs"]
            ]
        self._out_flow.dispatch(_text(status))

    def _on_status(self):
        # From an operation, not from a dispatch into this node: commit here
        self._send_flow()
        if self.parent_graph is not None:
            self.parent_graph.flush_outputs()

    def _get(self, request: dict | None):
        """Reading changes nothing: answered inside the dispatch that asked."""
        flow = self._flow
        graph_name = str((request or {}).get("graph") or "")
        try:
            if flow is None:
                raise GraphOperationError(409, "the flow cannot be read here")
            self._require_reach(graph_name)
            self._out_definition.dispatch(_text({"id": (request or {}).get("id", ""), **flow.graph_definition(graph_name)}))
        except GraphOperationError as e:
            self._out_result.dispatch(_text({
                "id": (request or {}).get("id", ""), "operation": "get", "graph": graph_name,
                "ok": False, "status": e.status, "error": e.message, "details": e.details,
            }))

    def _ask(self, operation: str, request: dict | None):
        if request is None:
            self._out_result.dispatch(_text({"id": "", "operation": operation, "graph": "", "ok": False, "status": 422, "error": "not a request"}))
            return
        if self._loop is None or self._flow is None:
            self._out_result.dispatch(_text({"id": request.get("id", ""), "operation": operation, "graph": "", "ok": False, "status": 409, "error": "the flow cannot be controlled here"}))
            return
        # After this dispatch has ended: the graph that asks may be the one that changes
        task = self._loop.create_task(self._run(operation, request))
        _RUNNING.add(task)
        task.add_done_callback(_RUNNING.discard)

    async def _run(self, operation: str, request: dict):
        async with self._turn:
            flow = self._flow
            if flow is None:
                return  # the node's graph stopped before its turn
            graph_name = str(request.get("graph") or "")
            result = {"id": request.get("id", ""), "operation": operation, "graph": graph_name, "ok": True, "status": 200}
            try:
                if operation != "startup":
                    self._require_reach(graph_name)
                if operation == "put":
                    result.update(await flow.put_graph_definition(
                        graph_name, request.get("definition"),
                        base_revision=request.get("base_revision"), editor_models=request.get("editor_models"),
                        validate_only=bool(request.get("validate_only", False)), start=bool(request.get("start", True)),
                    ))
                    result.pop("name", None)
                elif operation == "start":
                    await flow.start_graph(graph_name)
                elif operation == "stop":
                    await flow.stop_graph(graph_name)
                else:
                    graphs = request.get("graphs")
                    if not isinstance(graphs, list):
                        raise GraphOperationError(422, "'graphs' must be a list of graph names")
                    await flow.set_startup_graphs([str(name) for name in graphs])
            except GraphOperationError as e:
                result.update({"ok": False, "status": e.status, "error": e.message, "details": e.details})
            except Exception as e:
                logger.exception("%s: %s failed", self.name, operation)
                result.update({"ok": False, "status": 500, "error": f"{type(e).__name__}: {e}"})
            if not self.is_active:
                return  # this node's graph was replaced or stopped: the flow's state holds the outcome
            self._out_result.dispatch(_text(result))
            if self.parent_graph is not None:
                self.parent_graph.flush_outputs()
