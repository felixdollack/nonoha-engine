import asyncio
import contextlib
import hashlib
import pathlib
import time
from typing import Any, Callable
import logging
import pydantic

from nonoha_core.node import BaseNodeFlow
from nonoha_core.node_registry import NodeRegistry
from nonoha_core.port import (
    StaticTypeInputPort,
    StaticTypeOutputPort,
)
from nonoha_core.data_type import name_to_port_value_type

from .node import (
    FileNodeGraphPersist,
    NodeGraph,
    BaseNode,
    NodeGraphPersist,
)
from .data_storage import DataStorage
from .graph_files import NAME, GraphCipher, GraphFiles
from ..files import replace_file
from .models.file_model import NodeFlowModel, NodeGraphModel

logger = logging.getLogger(__name__)


class NodeFactory:
    def __init__(self, type_name: str, make_function: Callable[[str], BaseNode]):
        self._make_function = make_function
        self._type_name = type_name

    @property
    def type_name(self):
        return self._type_name

    def make_node(self, name: str) -> BaseNode:
        return self._make_function(name)


class GraphOperationError(Exception):
    """An operation on a graph that cannot be done.

    ``status`` is the HTTP status that says why (404 no such graph or node,
    403 the engine is read-only, 409 the state or revision is another one,
    422 the definition is not valid, 400 a node did not take its properties,
    500 the graph did not start or did not end, 503 the engine is shutting
    down); ``details`` lists what is wrong, one line each.
    """

    def __init__(self, status: int, message: str, details: list[str] | None = None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.details = details or []


_REVISION_CHARS = 16


def definition_revision(graph_model: NodeGraphModel) -> str:
    """The revision of a definition: a digest of its content, whatever the file's formatting."""
    text = graph_model.model_dump_json(exclude_defaults=True)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:_REVISION_CHARS]


class NodeFlow(BaseNodeFlow[NodeGraph]):
    """The graphs of one .vnf folder.

    Two things are kept apart: which graphs run now (the flow's graphs), and
    which are loaded when the engine starts (the list in flow.json). While
    the engine runs, a graph can be started, stopped and given another
    definition; the list is changed on its own (``set_startup_graphs``) and
    never by those operations.

    What starts or ends something that runs (a graph, a node of a running
    graph), and the end of the flow itself (``shut_down``), is done one at a
    time, in the order it was asked for. Ending waits, without blocking the
    event loop, until the nodes have ended what they held and the definition
    is on disk, and nothing is started before that: what one graph held is
    free when the next one takes it. While the end of a graph is waited for,
    ``status()`` says "stopping" for it (a start that succeeds does not wait
    for anything: it is done within one turn of the event loop).

    A graph runs only while the graphs it refers to run (a GraphProxy's
    target). So the startup list is loaded in its order: a graph refers only
    to graphs started before it (a GraphProxy whose target does not run
    then, listed after it or not at all, fails, and its graph is not
    started); a graph that running graphs refer to is neither
    stopped nor given another definition (its nodes, edges and ports can
    still be changed one by one). What the flow knows of a graph's
    references is what its nodes refer to now: a reference that arrives as
    a value while the graph runs (a GraphProxy's ``@graph_name`` port) is
    known from then on.
    """

    # How long a graph or a node may take to end before the operation gives
    # up. Nodes bound their own ends (a child that does not leave is killed):
    # this is for one that does not.
    _END_TIMEOUT_SECONDS = 60.0

    def __init__(self, node_registry: NodeRegistry, cipher: GraphCipher | None = None):
        super().__init__()
        self._operation_lock = asyncio.Lock()
        self._stopping: set[str] = set()  # graphs taken out of the flow whose end is waited for
        self._is_shut_down = False  # no operation is taken any more
        self._node_registry = node_registry
        # The flow's key: given, every graph file is read and written encrypted, and only so
        self._cipher = cipher
        self.readonly: bool = False
        self._dir_path: pathlib.Path | None = None  # the .vnf folder
        self._startup_graphs: list[str] = []  # the list in flow.json
        self._failures: dict[str, str] = {}  # graph -> why it is not running though it should be
        self._operations: dict[str, dict] = {}  # graph -> its last operation
        self._loading = False  # the startup list is being loaded: graphs still to come count as stopped
        self._status_callbacks: dict[int, Callable[[], None]] = {}

    def finalize(self):
        logger.info("NodeFlow finalizing")
        super().finalize()

    @contextlib.asynccontextmanager
    async def _turn(self):
        """One operation at a time, in the order they were asked for; none
        once the flow is shut down."""
        async with self._operation_lock:
            if self._is_shut_down:
                raise GraphOperationError(503, "The engine is shutting down")
            yield

    async def shut_down(self):
        """End every graph and take no operation any more.

        In the flow's turn: operations asked for before are done first, so
        that none of them goes on, or starts a graph, after the end.
        """
        async with self._operation_lock:
            if self._is_shut_down:
                return
            self._is_shut_down = True
            self.finalize()
            await self.wait_finalized()

    async def wait_finalized(self):
        """After finalize(): return when the graphs have ended (each on its
        own: one that does not end in time does not hold the others up)."""
        ends = {asyncio.create_task(graph.wait_finalized()): graph.name for graph in self.graphs.values()}
        if not ends:
            return
        _, late = await asyncio.wait(ends, timeout=self._END_TIMEOUT_SECONDS)
        for end, name in ends.items():
            if end in late:
                end.cancel()
                logger.error(f"Graph {name!r} did not end within {self._END_TIMEOUT_SECONDS:g} s")
            elif end.exception() is not None:
                logger.error(f"Graph {name!r} did not end cleanly: {_reason(end.exception())}")

    @property
    def node_registry(self):
        return self._node_registry

    # -- building and starting one graph ----------------------------------------------

    def _build_graph(
        self,
        name: str,
        graph_model: NodeGraphModel,
        persist: FileNodeGraphPersist | None = None,
    ) -> tuple[NodeGraph, list[dict[str, str]]]:
        """Make the graph with its nodes, ports and edges; nothing runs yet.

        The graph is not in the flow. Returns it with the edges that could not
        be made ({source, target, why}): they are kept as invalid edges, a
        rescue for when their ports are there again, and logged. A
        graph that fails to build (a node cannot be made or does not take its
        properties) is finalized.
        """
        graph = NodeGraph(name, graph_model.properties)
        try:
            not_made = self._fill_graph(graph, graph_model, persist)
        except Exception:
            self._discard_graph(graph)
            raise
        return graph, not_made

    @staticmethod
    def _discard_graph(graph: NodeGraph):
        """Finalize a graph that was built and is not in the flow (its nodes
        were never activated: they hold nothing to wait for)."""
        graph.finalize()
        graph.set_parent_flow(None)

    async def _abandon_graph(self, graph: NodeGraph):
        """End a graph that did not get to run: one that got into the flow is
        taken out and has ended when this returns (some of its nodes were
        activated), one that did not is discarded."""
        if self.get_graph(graph.name) is graph:
            await self._end_graph(graph)
        else:
            self._discard_graph(graph)

    def _fill_graph(
        self,
        graph: NodeGraph,
        graph_model: NodeGraphModel,
        persist: FileNodeGraphPersist | None,
    ) -> list[dict[str, str]]:
        preferred_name = graph.name
        # Attach the flow before applying node properties so graph-referencing
        # nodes (GraphProxy) can resolve previously loaded siblings.
        graph.set_parent_flow(self)
        if persist is not None:
            graph.set_persist(persist)
            # Set the persist to readonly for loading
            persist.readonly = True

        for node_name, node_model in graph_model.nodes.items():
            try:
                node = self._node_registry.create_node(node_model.type, node_name)
            except Exception as e:
                raise ValueError(
                    f"Failed to create node '{node_name}' (type: {node_model.type}) in graph '{preferred_name}'"
                ) from e
            graph.add_node(node)

            node.set_properties(node_model.properties)

            # Apply property groups from graph config
            if node_model.property_groups:
                node.set_property_groups(
                    [
                        {"keys": pg.keys, "dispatch_flags": pg.dispatch_flags}
                        for pg in node_model.property_groups
                    ]
                )

            # The dispatch flags the definition stores (only ports with one on)
            for port_name, port_model in node_model.inputs.items():
                port = node.inputs.get(port_name)
                if port is None:
                    # A port the node does not have (now): the graph keeps them
                    # for it, and the port takes them when it comes
                    graph.keep_missing_input_flags(node_name, port_name, port_model.dispatch_flags)
                elif len(port.dispatch_flags) != len(port_model.dispatch_flags):
                    logger.warning(
                        f"Node {node_name} port {port_name} dispatch flags length mismatch"
                    )
                else:
                    port.dispatch_flags = list(port_model.dispatch_flags)

        for input_name, input_model in graph_model.inputs.items():
            input_port = StaticTypeInputPort(
                input_name,
                [name_to_port_value_type(t) for t in input_model.types],
            )
            graph.add_input_port(input_port)

        for output_name, output_model in graph_model.outputs.items():
            output_port = StaticTypeOutputPort(
                output_name,
                [name_to_port_value_type(t) for t in output_model.types],
            )
            graph.add_output_port(output_port)

        # An edge that cannot be made stays as an invalid edge (a rescue for
        # when its ports are there again: a plugin's ports changed), and the
        # graph runs all the same
        not_made: list[dict[str, str]] = []
        dropped = False  # an entry that is no edge of the graph (listed twice, or no kind of edge)
        for edge in graph_model.edges:
            try:
                source_node_name, source_port_name = edge.source.split(".", 1)
                target_node_name, target_port_name = edge.target.split(".", 1)
                if source_node_name == "":
                    if target_node_name == "":
                        # No kind of edge joins an input of the graph to an output
                        # of it: nothing would make it deliver or take it away
                        why = "an input of the graph is not joined to an output of it (not kept)"
                        logger.warning(f"Edge {edge.source} -> {edge.target}: {why}")
                        not_made.append({"source": edge.source, "target": edge.target, "why": why})
                        dropped = True
                        continue
                    graph.connect_input_to_node(
                        source_port_name, target_node_name, target_port_name
                    )
                elif target_node_name == "":
                    graph.connect_node_to_output(
                        source_node_name, source_port_name, target_port_name
                    )
                else:
                    graph.connect_nodes(
                        source_node_name,
                        source_port_name,
                        target_node_name,
                        target_port_name,
                    )
            except (ValueError, KeyError) as e:
                if (edge.source, edge.target) in graph.get_edges():
                    dropped = True  # listed twice: the graph has it once
                    continue
                graph.add_invalid_edge(edge.source, edge.target)
                why = f"{e.args[0]!r} is not there" if isinstance(e, KeyError) else str(e)
                logger.warning(f"Edge {edge.source} -> {edge.target} stored as invalid: {why}")
                not_made.append({"source": edge.source, "target": edge.target, "why": why})
        if dropped:
            # The definition the graph runs from (and saves) has the graph's edges, each once
            edges = graph.get_edges()
            graph_model.edges = list(
                {(e.source, e.target): e for e in graph_model.edges if (e.source, e.target) in edges}.values()
            )

        # Dispatch properties to nodes
        graph.set_properties(graph_model.properties)
        return not_made

    def _start_graph(self, graph: NodeGraph, persist: FileNodeGraphPersist | None):
        """Put a built graph in the flow and run it."""
        if persist is not None:
            persist.readonly = self.readonly

            graph.set_data_storage(DataStorage(
                persist.data_dir_path,
                readonly=persist.readonly,
            ))

        # From here the graph exchanges values with the graphs it refers to
        self.add_graph(graph)

        # Activate all nodes after loading is complete
        for node in graph.nodes.values():
            node._do_activate()

        graph.notify_graph_loaded()

        # Configuration contract: the loader commits the whole load batch
        # (set_properties/activate/graph_loaded emissions) with one flush.
        graph.flush_outputs()

    async def _load_graph(
        self,
        preferred_name: str,
        graph_model: NodeGraphModel,
        persist: FileNodeGraphPersist | None = None,
    ):
        if preferred_name in self.graph_names:
            preferred_name = preferred_name + "_"
        graph, _ = self._build_graph(preferred_name, graph_model, persist)  # (edges not made: logged)
        try:
            self._start_graph(graph, persist)
        except Exception:
            # A graph that did not start does not stay half started, and what
            # it took has ended before anything else is started
            await self._abandon_graph(graph)
            raise
        return graph

    # -- reading definitions -----------------------------------------------------------

    @staticmethod
    def _read_definition(files: GraphFiles) -> NodeGraphModel:
        """The definition in a .vng folder; raises ValueError saying what is wrong with it."""
        text = files.read_definition()
        try:
            return NodeGraphModel.model_validate_json(text)
        except Exception as e:
            raise ValueError(f"Failed to parse graph file: {files.definition_path}") from e

    def _files(self, graph_dir: pathlib.Path) -> GraphFiles:
        return GraphFiles(graph_dir, self._cipher)

    async def load_node_flow_from_path(self, dir_path: pathlib.Path, continue_on_graph_error: bool = False):
        """Load the graphs flow.json lists.

        A graph that cannot be loaded stops the start (the default), or, with
        ``continue_on_graph_error``, is left out and reported by ``status()``.
        In the flow's turn: what a node of a loaded graph asks for is done
        when the whole list is loaded.
        """
        if dir_path.suffix != ".vnf":
            raise ValueError(f"Invalid file extension for VNF: {dir_path}")

        flow_file_path = dir_path / "flow.json"
        try:
            with open(flow_file_path, encoding="utf-8") as f:
                flow_model = NodeFlowModel.model_validate_json(f.read())
        except FileNotFoundError:
            raise FileNotFoundError(f"VNF flow file not found: {flow_file_path}")
        except Exception as e:
            raise ValueError(f"Failed to parse VNF flow file: {flow_file_path}") from e

        async with self._turn():
            await self._load_startup_graphs(dir_path, flow_model.graphs, continue_on_graph_error)
        # Who follows the flow's state saw it while graphs were still to come
        self._tell_status()

    async def _load_startup_graphs(self, dir_path: pathlib.Path, names: list[str], continue_on_graph_error: bool):
        self._dir_path = dir_path
        self._startup_graphs = list(names)
        self._loading = True
        try:
            # In the order of the list: a graph refers only to graphs started
            # before it (a proxy whose target is listed after it fails)
            for graph_name in names:
                try:
                    files = self._files(dir_path / "graphs" / f"{graph_name}.vng")
                    graph_model = self._read_definition(files)
                    await self._load_graph(graph_name, graph_model, FileNodeGraphPersist(graph_model, files))
                except Exception as e:
                    if not continue_on_graph_error:
                        raise RuntimeError(
                            f"Failed to load graph '{graph_name}' in VNF: {dir_path}"
                        ) from e
                    reason = _reason(e)
                    self._failures[graph_name] = reason
                    logger.error(f"Graph '{graph_name}' was not loaded: {reason}")
        finally:
            self._loading = False

    # -- the state of the flow -------------------------------------------------------

    def subscribe_status(self, key: int, callback: Callable[[], None]):
        """Register a callback fired after each operation on a graph or the startup list."""
        self._status_callbacks[key] = callback

    def unsubscribe_status(self, key: int):
        self._status_callbacks.pop(key, None)

    def _graph_dir(self, name: str) -> pathlib.Path:
        if self._dir_path is None:
            raise GraphOperationError(409, "The engine runs without a flow folder")
        if not NAME.fullmatch(name):
            raise GraphOperationError(422, f"Not a graph name: {name!r} (letters, digits, '_' and '-')")
        return self._dir_path / "graphs" / f"{name}.vng"

    def _has_definition(self, name: str) -> bool:
        return self._files(self._graph_dir(name)).has_definition()

    def _definition_of(self, name: str) -> NodeGraphModel:
        """A graph's definition: the running graph's (as it is now), else the
        file's. ValueError when there is none; GraphOperationError 422 for a
        name that is not a graph name."""
        graph = self.get_graph(name)
        if graph is not None and graph.persist is not None:
            return graph.persist.model
        return self._read_definition(self._files(self._graph_dir(name)))

    def revision_of(self, name: str) -> str | None:
        """The revision of a graph's definition; None when there is none."""
        try:
            return definition_revision(self._definition_of(name))
        except ValueError:
            return None

    def is_visible(self, name: str) -> bool:
        """Whether clients below full see inside the graph: a running graph not marked hidden.

        A graph that does not run counts as hidden: what its definition says is not known now.
        """
        graph = self.get_graph(name)
        return graph is not None and (graph.persist is None or not graph.persist.model.hidden)

    def is_hidden(self, name: str) -> bool:
        """Whether the graph's definition marks it hidden.

        False for a name without a definition (a graph still to be made).
        """
        try:
            return self._definition_of(name).hidden
        except (ValueError, GraphOperationError):
            return False

    def set_hidden(self, name: str, hidden: bool):
        """Mark a running graph hidden (only full clients see inside it) or visible; saved in its definition."""
        graph = self.get_graph(name)
        if graph is None or graph.persist is None:
            raise GraphOperationError(404, f"Graph {name!r} is not running")
        if self.readonly:
            raise GraphOperationError(403, "The engine is read-only: definitions cannot be changed")
        graph.persist.set_hidden(hidden)
        self._done(name, "hide" if hidden else "show")

    def status(self) -> dict:
        """What runs, what is on the startup list and what did not load."""
        names = list(self._startup_graphs)
        names += [name for name in self.graph_names if name not in names]
        if self._dir_path is not None and (self._dir_path / "graphs").is_dir():
            on_disk = sorted(path.stem for path in (self._dir_path / "graphs").glob("*.vng") if path.is_dir())
            names += [name for name in on_disk if name not in names]
        graphs = []
        for name in names:
            state = self._state_of(name)
            graphs.append({
                "name": name,
                "state": state,
                "startup": name in self._startup_graphs,
                "error": None if state == "running" else self._failures.get(name),
                "operation": self._operations.get(name),
            })
        return {"readonly": self.readonly, "loading": self._loading, "graphs": graphs}

    def _state_of(self, name: str) -> str:
        if self.get_graph(name) is not None:
            return "running"
        if name in self._stopping:
            return "stopping"
        return "failed" if name in self._failures else "stopped"

    def _done(self, name: str, operation: str, error: GraphOperationError | None = None):
        """Record the outcome of an operation on ``name`` and tell who follows the flow's state."""
        record: dict[str, Any] = {"operation": operation, "ok": error is None, "at": time.time()}
        if error is not None:
            record["error"] = error.message
            record["details"] = error.details
        self._operations[name] = record
        if error is None:
            self._failures.pop(name, None)
        self._tell_status()

    def _tell_status(self):
        for callback in list(self._status_callbacks.values()):
            try:
                callback()
            except Exception:
                logger.exception("A flow status callback failed")

    # -- operations on what runs now ----------------------------------------------------

    def graph_definition(self, name: str) -> dict:
        """A graph's definition with its revision."""
        try:
            model = self._definition_of(name)
        except ValueError:
            raise GraphOperationError(404, f"No definition of graph {name!r}") from None
        return {
            "name": name,
            "state": self._state_of(name),
            "revision": definition_revision(model),
            "definition": model.model_dump(mode="json", exclude_defaults=True),
        }

    def _require_no_referrers(self, name: str):
        referrers = self.find_referrers(name)
        if referrers:
            raise GraphOperationError(
                409, f"Graph {name!r} is referred to by graphs that run: stop them first", referrers
            )

    async def _end_graph(self, graph: NodeGraph):
        """Take a running graph out of the flow and wait until it has ended
        (``status()`` says "stopping" meanwhile).

        GraphOperationError 500 when it does not end, in time or at all: it
        is out of the flow then, but what its nodes held may not be free.
        """
        name = graph.name
        self._stopping.add(name)
        try:
            self.remove_graph(name)
            graph.close_endpoints()
            async with asyncio.timeout(self._END_TIMEOUT_SECONDS):
                await graph.wait_finalized()
        except TimeoutError:
            raise GraphOperationError(
                500, f"Graph {name!r} was stopped but has not ended", [f"no end within {self._END_TIMEOUT_SECONDS:g} s"]
            ) from None
        except Exception as e:
            raise GraphOperationError(500, f"Graph {name!r} was stopped but has not ended", [_reason(e)]) from e
        finally:
            self._stopping.remove(name)

    async def stop_graph(self, name: str):
        """Stop a running graph and wait until it has ended. Its definition and the startup list stay as they are.

        Refused (409) while graphs that run refer to it.
        """
        async with self._turn():
            graph = self.get_graph(name)
            if graph is None:
                raise GraphOperationError(404, f"Graph {name!r} is not running")
            self._require_no_referrers(name)
            try:
                await self._end_graph(graph)
            except GraphOperationError as e:
                self._done(name, "stop", e)
                raise
            self._done(name, "stop")

    async def start_graph(self, name: str):
        """Start a graph from its definition on disk.

        422 when it does not load: also when a graph it refers to does not run.
        """
        async with self._turn():
            await self._start_graph_from_disk(name)

    async def _start_graph_from_disk(self, name: str):
        if self.get_graph(name) is not None:
            raise GraphOperationError(409, f"Graph {name!r} is running")
        graph_dir = self._graph_dir(name)
        try:
            files = self._files(graph_dir)
            graph_model = self._read_definition(files)
            await self._load_graph(name, graph_model, FileNodeGraphPersist(graph_model, files))
        except Exception as e:
            error = e if isinstance(e, GraphOperationError) else GraphOperationError(422, f"Graph {name!r} did not start", [_reason(e)])
            self._failures[name] = error.details[0] if error.details else error.message
            self._done(name, "start", error)
            raise error from e
        self._done(name, "start")

    async def put_graph_definition(
        self,
        name: str,
        definition: Any,
        base_revision: str | None = None,
        editor_models: dict[str, dict[str, Any]] | None = None,
        validate_only: bool = False,
        start: bool = True,
    ) -> dict:
        """Give a graph a definition: a new graph, or another definition for one that exists.

        The definition is built first (every node made, every edge connected)
        while the present graph still runs: a definition that does not build
        (a node cannot be made or does not take its properties) changes
        nothing. An edge that cannot be made does not stop it, as at a load:
        it is kept as an invalid edge and logged, and the answer lists it
        (``invalid_edges``, also with ``validate_only``). Then the present
        graph is stopped and has ended, the files are written and the new
        graph is started; when it does not start, the earlier definition is
        put back and started again.

        Refused (409) for a running graph that graphs which run refer to
        (``validate_only`` is not: it changes nothing).

        ``base_revision``: the revision the caller made its definition from.
        When the graph has another one by now, nothing is done (409): someone
        else changed it, and putting would undo that change. Required when
        the graph has a definition.

        ``editor_models``: {editor: {model: content}} written with the
        definition, so that a layout never belongs to another definition.
        """
        async with self._turn():
            return await self._put_graph_definition(name, definition, base_revision, editor_models or {}, validate_only, start)

    async def _put_graph_definition(
        self,
        name: str,
        definition: Any,
        base_revision: str | None,
        editor_models: dict[str, dict[str, Any]],
        validate_only: bool,
        start: bool,
    ) -> dict:
        graph_dir = self._graph_dir(name)
        try:
            graph_model = NodeGraphModel.model_validate(definition)
        except pydantic.ValidationError as e:
            raise GraphOperationError(422, "Not a graph definition", [f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors()]) from None
        current = self.revision_of(name)
        if current is not None and base_revision != current:
            raise GraphOperationError(409, f"Graph {name!r} is at revision {current}, not {base_revision}: read it again", [current])

        old = self.get_graph(name)
        if old is not None and not validate_only:
            self._require_no_referrers(name)
        persist = FileNodeGraphPersist(graph_model, self._files(graph_dir))
        try:
            model_paths = [
                persist.files.editor_model_path(editor_name, model_name)
                for editor_name, models in editor_models.items()
                for model_name in models
            ]
        except ValueError as e:
            raise GraphOperationError(422, str(e)) from None
        try:
            new, not_made = self._build_graph(name, graph_model, persist)
        except Exception as e:
            raise GraphOperationError(422, "The definition does not build", [_reason(e)]) from e

        if validate_only:
            self._discard_graph(new)
            return {"name": name, "valid": True, "revision": current, "invalid_edges": not_made}
        if self.readonly:
            self._discard_graph(new)
            raise GraphOperationError(403, "The engine is read-only: definitions cannot be changed")

        # From here on the graph changes.
        if old is not None:
            try:
                await self._end_graph(old)  # its definition is on disk as it was last
            except GraphOperationError as e:
                self._discard_graph(new)
                error = GraphOperationError(500, f"{e.message}; nothing of the new definition was written", e.details)
                self._failures[name] = error.message
                self._done(name, "put", error)
                raise error from e

        # Keep what is needed to go back; the files are read and written off the event loop
        graph_file = persist.files.definition_path
        earlier: dict[pathlib.Path, bytes | None] = {}

        def keep_earlier():
            for path in (graph_file, *model_paths):
                earlier[path] = path.read_bytes() if path.exists() else None

        def write_editor_models():
            for editor_name, models in editor_models.items():
                for model_name, content in models.items():
                    persist.files.write_editor_model(editor_name, model_name, content)

        def put_earlier_back():
            for path, data in earlier.items():
                if data is None:
                    path.unlink(missing_ok=True)
                else:
                    replace_file(path, data)

        try:
            await asyncio.to_thread(keep_earlier)
            await persist.save()
            await asyncio.to_thread(write_editor_models)
            if old is not None or start:
                self._start_graph(new, persist)
            else:
                self._discard_graph(new)
        except Exception as e:
            # Back to the earlier definition
            restored = ""
            try:
                await self._abandon_graph(new)
                await asyncio.to_thread(put_earlier_back)
                if old is not None:
                    await self._start_graph_from_disk(name)
                    restored = "; the earlier definition runs again"
            except Exception as again:
                restored = f"; the earlier definition did not start either ({_reason(again)})"
            error = e if isinstance(e, GraphOperationError) else GraphOperationError(500, f"Graph {name!r} did not start with the new definition{restored}", [_reason(e)])
            self._done(name, "put", error)
            raise error from e

        running = self.get_graph(name) is not None
        self._done(name, "put")
        return {
            "name": name, "valid": True, "state": "running" if running else "stopped",
            "revision": self.revision_of(name), "invalid_edges": not_made,
        }

    # -- one node of a running graph -----------------------------------------------------

    async def add_node(
        self, graph_name: str, node_type: str, preferred_name: str | None, properties: dict[str, Any] | None
    ) -> BaseNode:
        """Put a new node in a running graph: named, added, given its properties, activated.

        A node that does not take its properties is not kept (400, saying
        why). 404 when the graph does not run (any more: this waited for its
        turn) or the node type is not known.
        """
        async with self._turn():
            graph = self.get_graph(graph_name)
            if graph is None:
                raise GraphOperationError(404, "Graph not found")
            definition = self._node_registry.node_definitions.get(node_type)
            if definition is None:
                raise GraphOperationError(404, "Node type not found")

            node_name = preferred_name
            if node_name is not None and graph.get_node(node_name) is not None:
                node_name = f"{preferred_name}_{graph.max_node_id + 1}"
            if node_name is None:
                node_name = f"{node_type}_{graph.max_node_id + 1}"

            node = definition.factory(node_name)
            graph.add_node(node)
            if properties is not None:
                try:
                    node.set_properties(properties)
                except Exception as e:
                    await self._remove_node(graph, node_name)
                    raise GraphOperationError(400, str(e)) from e
            node._do_activate()

            # Configuration contract: set_properties/activate may make nodes
            # emit; the caller commits once after the batch (see
            # BaseNodeGraph.flush_outputs).
            graph.flush_outputs()
            return node

    async def remove_node(self, graph_name: str, node_name: str):
        """Take a node out of a running graph and wait until it has ended.

        404 when the graph does not run or has no such node (any more: this
        waited for its turn); 500 when the node does not end.
        """
        async with self._turn():
            graph = self.get_graph(graph_name)
            if graph is None:
                raise GraphOperationError(404, "Graph not found")
            if graph.get_node(node_name) is None:
                raise GraphOperationError(404, "Node not found")
            await self._remove_node(graph, node_name)

    async def _remove_node(self, graph: NodeGraph, node_name: str):
        node = graph.get_node(node_name)
        graph.remove_node(node_name)
        try:
            async with asyncio.timeout(self._END_TIMEOUT_SECONDS):
                await node.wait_finalized()
        except TimeoutError:
            raise GraphOperationError(
                500, f"Node {node_name!r} was removed but has not ended", [f"no end within {self._END_TIMEOUT_SECONDS:g} s"]
            ) from None
        except Exception as e:
            raise GraphOperationError(500, f"Node {node_name!r} was removed but has not ended", [_reason(e)]) from e

    # -- the startup list ----------------------------------------------------------------

    async def set_startup_graphs(self, names: list[str]):
        """Replace the list of graphs loaded when the engine starts (flow.json): they start in this order.

        What runs now does not change. Done in its turn, as the operations
        on graphs are: a graph that was just given its definition can be
        listed by the next request. (A listed graph that refers to a graph
        listed after it, or not listed, fails when the engine starts, saying
        which: the list is not held to the definitions, which change after it.)
        """
        async with self._turn():
            if self.readonly:
                raise GraphOperationError(403, "The engine is read-only: the startup list cannot be changed")
            if self._dir_path is None:
                raise GraphOperationError(409, "The engine runs without a flow folder")
            if len(set(names)) != len(names):
                raise GraphOperationError(422, "A graph is listed twice")
            missing = [name for name in names if not self._has_definition(name)]
            if missing:
                raise GraphOperationError(422, "Graphs without a definition cannot be listed", missing)
            text = NodeFlowModel(graphs=list(names)).model_dump_json(indent=2)
            replace_file(self._dir_path / "flow.json", text.encode("utf-8"))
            self._startup_graphs = list(names)
            for name in list(self._failures):
                if name not in names:
                    del self._failures[name]
            self._done("", "startup")


def _reason(error: BaseException) -> str:
    """An error with its causes, on one line."""
    parts = []
    seen: BaseException | None = error
    while seen is not None and len(parts) < 4:
        text = str(seen) or type(seen).__name__
        if text not in parts:
            parts.append(text)
        seen = seen.__cause__
    return ": ".join(parts)
