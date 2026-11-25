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

    ``status`` is the HTTP status that says why (404 no such graph, 403 the
    engine is read-only, 409 the state or revision is another one, 422 the
    definition is not valid, 500 the graph did not start); ``details`` lists
    what is wrong, one line each.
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

    Operations do their work without awaiting, so nothing else on the event
    loop sees a graph half replaced.
    """

    def __init__(self, node_registry: NodeRegistry, cipher: GraphCipher | None = None):
        super().__init__()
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

    @property
    def node_registry(self):
        return self._node_registry

    # -- building and starting one graph ----------------------------------------------

    def _build_graph(
        self,
        name: str,
        graph_model: NodeGraphModel,
        persist: FileNodeGraphPersist | None = None,
        strict: bool = False,
    ) -> NodeGraph:
        """Make the graph with its nodes, ports and edges; nothing runs yet.

        The graph is not in the flow. ``strict``: an edge that cannot be made
        is an error (GraphOperationError 422) instead of being kept as an
        invalid edge; a graph that fails to build is finalized.
        """
        graph = NodeGraph(name, graph_model.properties)
        try:
            self._fill_graph(graph, graph_model, persist, strict)
        except Exception:
            graph.finalize()
            graph.set_parent_flow(None)
            raise
        return graph

    def _fill_graph(
        self,
        graph: NodeGraph,
        graph_model: NodeGraphModel,
        persist: FileNodeGraphPersist | None,
        strict: bool,
    ):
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

            for port_name, port in node.inputs.items():
                port_model = node_model.inputs.get(port_name)
                if port_model is None:
                    continue
                if len(port.dispatch_flags) != len(port_model.dispatch_flags):
                    logger.warning(
                        f"Node {node_name} port {port_name} dispatch flags length mismatch"
                    )
                    continue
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

        invalid_edges: list[str] = []
        for edge in graph_model.edges:
            source_node_name, source_port_name = edge.source.split(".", 1)
            target_node_name, target_port_name = edge.target.split(".", 1)

            try:
                if source_node_name == "" and target_node_name != "":
                    graph.connect_input_to_node(
                        source_port_name, target_node_name, target_port_name
                    )
                elif source_node_name != "" and target_node_name == "":
                    graph.connect_node_to_output(
                        source_node_name, source_port_name, target_port_name
                    )
                elif source_node_name != "" and target_node_name != "":
                    graph.connect_nodes(
                        source_node_name,
                        source_port_name,
                        target_node_name,
                        target_port_name,
                    )
            except (ValueError, KeyError) as e:
                if strict:
                    invalid_edges.append(f"edge {edge.source} -> {edge.target}: {e}")
                    continue
                # Store as invalid edge (no callback, edge record preserved)
                graph.add_invalid_edge(edge.source, edge.target)
                logger.warning(
                    f"Edge {edge.source} -> {edge.target} stored as invalid: {e}"
                )
        if invalid_edges:
            raise GraphOperationError(422, "The definition has edges that cannot be made", invalid_edges)

        # Dispatch properties to nodes
        graph.set_properties(graph_model.properties)

    def _start_graph(self, graph: NodeGraph, persist: FileNodeGraphPersist | None):
        """Put a built graph in the flow and run it."""
        self.add_graph(graph)

        if persist is not None:
            persist.readonly = self.readonly

            graph.set_data_storage(DataStorage(
                persist.data_dir_path,
                readonly=persist.readonly,
            ))

        # Activate all nodes after loading is complete
        for node in graph.nodes.values():
            node._do_activate()

        graph.notify_graph_loaded()

        # Configuration contract: the loader commits the whole load batch
        # (set_properties/activate/graph_loaded emissions) with one flush.
        graph.flush_outputs()

    def _load_graph(
        self,
        preferred_name: str,
        graph_model: NodeGraphModel,
        persist: FileNodeGraphPersist | None = None,
    ):
        if preferred_name in self.graph_names:
            preferred_name = preferred_name + "_"
        graph = self._build_graph(preferred_name, graph_model, persist)
        try:
            self._start_graph(graph, persist)
        except Exception:
            # A graph that did not start does not stay half started
            if self.get_graph(graph.name) is graph:
                self.remove_graph(graph.name)
            else:
                graph.finalize()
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

    async def load_graph_from_path(self, dir_path: pathlib.Path):
        if dir_path.suffix != ".vng":
            raise ValueError(f"Invalid file extension for graph: {dir_path}")
        files = self._files(dir_path)
        graph_model = self._read_definition(files)
        return self._load_graph(dir_path.stem, graph_model, FileNodeGraphPersist(graph_model, files))

    async def load_node_flow_from_path(self, dir_path: pathlib.Path, continue_on_graph_error: bool = False):
        """Load the graphs flow.json lists.

        A graph that cannot be loaded stops the start (the default), or, with
        ``continue_on_graph_error``, is left out and reported by ``status()``.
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

        self._dir_path = dir_path
        self._startup_graphs = list(flow_model.graphs)
        self._loading = True
        try:
            for graph_name in flow_model.graphs:
                graph_dir = dir_path / "graphs" / f"{graph_name}.vng"
                try:
                    await self.load_graph_from_path(graph_dir)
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
        # Who follows the flow's state saw it while graphs were still to come
        self._tell_status()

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

    def revision_of(self, name: str) -> str | None:
        """The revision of a graph's definition: the running graph's, else the file's; None when there is none."""
        graph = self.get_graph(name)
        if graph is not None and graph.persist is not None:
            return graph.persist.revision()
        try:
            return definition_revision(self._read_definition(self._files(self._graph_dir(name))))
        except ValueError:
            return None

    def is_visible(self, name: str) -> bool:
        """Whether clients below full see inside the graph: a running graph not marked hidden.

        A graph that does not run counts as hidden: what its definition says is not known now.
        """
        graph = self.get_graph(name)
        return graph is not None and (graph.persist is None or not graph.persist.model.hidden)

    def is_hidden(self, name: str) -> bool:
        """Whether the graph's definition marks it hidden: the running graph's, else the file's.

        False for a name without a definition (a graph still to be made).
        """
        graph = self.get_graph(name)
        if graph is not None and graph.persist is not None:
            return graph.persist.model.hidden
        try:
            return self._read_definition(self._files(self._graph_dir(name))).hidden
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
            running = self.get_graph(name) is not None
            failure = None if running else self._failures.get(name)
            graphs.append({
                "name": name,
                "state": "running" if running else "failed" if failure else "stopped",
                "startup": name in self._startup_graphs,
                "error": failure,
                "operation": self._operations.get(name),
            })
        return {"readonly": self.readonly, "loading": self._loading, "graphs": graphs}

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
        """A graph's definition with its revision (the running graph's, else the file's)."""
        graph = self.get_graph(name)
        if graph is not None and graph.persist is not None:
            model = graph.persist.model
        else:
            try:
                model = self._read_definition(self._files(self._graph_dir(name)))
            except ValueError:
                raise GraphOperationError(404, f"No definition of graph {name!r}") from None
        return {
            "name": name,
            "state": "running" if graph is not None else "stopped",
            "revision": definition_revision(model),
            "definition": model.model_dump(mode="json", exclude_defaults=True),
        }

    def stop_graph(self, name: str):
        """Stop a running graph. Its definition and the startup list stay as they are."""
        graph = self.get_graph(name)
        if graph is None:
            raise GraphOperationError(404, f"Graph {name!r} is not running")
        self.remove_graph(name)
        graph.close_endpoints()
        self._done(name, "stop")

    def start_graph(self, name: str):
        """Start a graph from its definition on disk."""
        if self.get_graph(name) is not None:
            raise GraphOperationError(409, f"Graph {name!r} is running")
        graph_dir = self._graph_dir(name)
        try:
            files = self._files(graph_dir)
            graph_model = self._read_definition(files)
            self._load_graph(name, graph_model, FileNodeGraphPersist(graph_model, files))
        except Exception as e:
            error = e if isinstance(e, GraphOperationError) else GraphOperationError(422, f"Graph {name!r} did not start", [_reason(e)])
            self._failures[name] = error.details[0] if error.details else error.message
            self._done(name, "start", error)
            raise error from e
        self._done(name, "start")

    def put_graph_definition(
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
        changes nothing. Then the present graph is stopped, the files are
        written and the new graph is started; when it does not start, the
        earlier definition is put back and started again.

        ``base_revision``: the revision the caller made its definition from.
        When the graph has another one by now, nothing is done (409): someone
        else changed it, and putting would undo that change. Required when
        the graph has a definition.

        ``editor_models``: {editor: {model: content}} written with the
        definition, so that a layout never belongs to another definition.
        """
        graph_dir = self._graph_dir(name)
        try:
            graph_model = NodeGraphModel.model_validate(definition)
        except pydantic.ValidationError as e:
            raise GraphOperationError(422, "Not a graph definition", [f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors()]) from None
        current = self.revision_of(name)
        if current is not None and base_revision != current:
            raise GraphOperationError(409, f"Graph {name!r} is at revision {current}, not {base_revision}: read it again", [current])

        old = self.get_graph(name)
        persist = FileNodeGraphPersist(graph_model, self._files(graph_dir))
        try:
            new = self._build_graph(name, graph_model, persist, strict=True)
        except GraphOperationError:
            raise
        except Exception as e:
            raise GraphOperationError(422, "The definition does not build", [_reason(e)]) from e

        def discard():
            new.finalize()
            new.set_parent_flow(None)

        if validate_only:
            discard()
            return {"name": name, "valid": True, "revision": current}
        if self.readonly:
            discard()
            raise GraphOperationError(403, "The engine is read-only: definitions cannot be changed")

        # From here on the graph changes. Keep what is needed to go back.
        graph_file = persist.files.definition_path
        if old is not None:
            self.remove_graph(name)  # writes what it had not saved yet
            old.close_endpoints()
        earlier = graph_file.read_bytes() if graph_file.exists() else None
        earlier_models: dict[pathlib.Path, bytes | None] = {}
        try:
            persist.write_now()
            for editor_name, models in (editor_models or {}).items():
                for model_name, content in models.items():
                    try:
                        path = persist.files.editor_model_path(editor_name, model_name)
                    except ValueError as e:
                        raise GraphOperationError(422, str(e)) from None
                    earlier_models[path] = path.read_bytes() if path.exists() else None
                    persist.files.write_editor_model(editor_name, model_name, content)
            if old is not None or start:
                self._start_graph(new, persist)
            else:
                discard()
        except Exception as e:
            # Back to the earlier definition
            if self.get_graph(name) is new:
                self.remove_graph(name)
            else:
                discard()
            for path, data in earlier_models.items():
                if data is None:
                    path.unlink(missing_ok=True)
                else:
                    replace_file(path, data)
            if earlier is None:
                graph_file.unlink(missing_ok=True)
            else:
                replace_file(graph_file, earlier)
            restored = ""
            if old is not None:
                try:
                    self.start_graph(name)
                    restored = "; the earlier definition runs again"
                except GraphOperationError as again:
                    restored = f"; the earlier definition did not start either ({again.message})"
            error = e if isinstance(e, GraphOperationError) else GraphOperationError(500, f"Graph {name!r} did not start with the new definition{restored}", [_reason(e)])
            self._done(name, "put", error)
            raise error from e

        running = self.get_graph(name) is not None
        self._done(name, "put")
        return {"name": name, "valid": True, "state": "running" if running else "stopped", "revision": self.revision_of(name)}

    # -- the startup list ----------------------------------------------------------------

    def set_startup_graphs(self, names: list[str]):
        """Replace the list of graphs loaded when the engine starts (flow.json), in this order.

        What runs now does not change.
        """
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
