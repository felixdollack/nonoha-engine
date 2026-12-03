import asyncio
import errno
import logging
from typing import Any
from fastapi import Body, HTTPException, Request, Response, UploadFile, WebSocket
from fastapi.responses import JSONResponse
from starlette.responses import FileResponse
import traceback

from .. import env_file
from ..access import Access, AccessError, Client, Level, checked_router, route_check
from ..env_settings import EnvSettingError, EnvSettings, declared_env
from .catalog import catalog
from .inspector_ws import InspectorHost
from .node_flow import GraphOperationError, NodeFlow
from .models import protocol_model
from .node import PropertyDataType
from .data_storage import DataStorage, purge_trash_entry
from nonoha_core.data_type import name_to_port_value_type
from nonoha_core.port import (
    StaticTypeInputPort,
    StaticTypeOutputPort,
    port_values_to_bytes,
)

logger = logging.getLogger(__name__)

# Sent with a data file: shown in a browser, it is a sandboxed document of no origin, and it is
# taken for what its type says
# A data file changes while a page has it open (a job's record, a report): the browser asks each time whether
# it changed (the ETag answers with 304 when not), never keeps an old copy by its own guess
_FILE_HEADERS = {"content-security-policy": "sandbox", "x-content-type-options": "nosniff", "cache-control": "no-cache"}
# A data link's file also keeps its address (which carries the link) out of what it loads
_LINK_FILE_HEADERS = {**_FILE_HEADERS, "referrer-policy": "no-referrer"}

_P = "/node-flow"
_G = _P + "/graphs/{graph_name}"
# The level each route needs (docs: "Access"). A route that is not here needs "full": every
# route is listed, this only keeps a forgotten one closed.
ROUTE_LEVELS: dict[tuple[str, str], Level] = {
    # Anyone: what a client needs to know before it has a token
    ("GET", _P + "/capabilities"): Level.NONE,
    ("GET", _P + "/tokens/me"): Level.NONE,
    ("GET", _P + "/data-links/{link}/{file_path:path}"): Level.NONE,  # the link is checked itself
    # interact: read what the flow offers and exchange values with its graphs. Stores nothing: every
    # reading route of the flow (GET, HEAD) is here, and a data link is a signature, not a record
    ("GET", _P + "/plugins"): Level.INTERACT,
    ("GET", _P + "/catalog/nodes"): Level.INTERACT,
    ("GET", _P + "/env"): Level.INTERACT,  # names and status only; below full, not where the file is
    ("GET", _P + "/graphs"): Level.INTERACT,
    ("GET", _P + "/flow"): Level.INTERACT,
    ("GET", _G + "/definition"): Level.INTERACT,
    ("GET", _G + "/nodes"): Level.INTERACT,
    ("GET", _G + "/nodes/{node_name}"): Level.INTERACT,
    ("GET", _G + "/nodes/{node_name}/properties"): Level.INTERACT,
    ("GET", _G + "/properties"): Level.INTERACT,
    ("GET", _G + "/inputs"): Level.INTERACT,
    ("GET", _G + "/outputs"): Level.INTERACT,
    ("GET", _G + "/outputs/{output_name}/values"): Level.INTERACT,
    ("GET", _G + "/edges"): Level.INTERACT,
    ("GET", _G + "/editors/{editor_name}/models/{model_name}"): Level.INTERACT,
    ("GET", _G + "/data/{file_path:path}"): Level.INTERACT,
    ("GET", _G + "/data/"): Level.INTERACT,
    ("WS", _G + "/endpoint/ws"): Level.INTERACT,
    ("POST", _G + "/data-links"): Level.INTERACT,
    # use: also set up what the flow offers (changes that are stored)
    ("PUT", _P + "/env/{name}"): Level.USE,
    ("DELETE", _P + "/env/{name}"): Level.USE,
    ("PATCH", _G + "/properties"): Level.USE,
    ("PUT", _G + "/data/{file_path:path}"): Level.USE,
    ("POST", _G + "/data/{file_path:path}"): Level.USE,
    ("DELETE", _G + "/data/{file_path:path}"): Level.USE,
    # The engine has one inspector: its sessions are few and shared with the editor, and a session may end
    # the engine-wide pause that protects the event loop
    ("WS", _G + "/inspector/ws"): Level.USE,
    # full: change the design and run the engine
    ("POST", _P + "/graphs"): Level.FULL,
    ("PUT", _P + "/flow/startup"): Level.FULL,
    ("PUT", _G + "/definition"): Level.FULL,
    ("PUT", _G + "/hidden"): Level.FULL,
    ("POST", _G + "/start"): Level.FULL,
    ("POST", _G + "/stop"): Level.FULL,
    ("POST", _G + "/nodes"): Level.FULL,
    ("DELETE", _G + "/nodes/{node_name}"): Level.FULL,
    ("PATCH", _G + "/nodes/{node_name}/properties"): Level.FULL,
    ("PATCH", _G + "/nodes/{node_name}/property-groups"): Level.FULL,
    ("PATCH", _G + "/nodes/{node_name}/inputs/{input_name}"): Level.FULL,
    ("POST", _G + "/inputs"): Level.FULL,
    ("DELETE", _G + "/inputs/{input_name}"): Level.FULL,
    ("POST", _G + "/outputs"): Level.FULL,
    ("DELETE", _G + "/outputs/{output_name}"): Level.FULL,
    ("POST", _G + "/edges"): Level.FULL,
    ("DELETE", _G + "/edges/{edge_key}"): Level.FULL,
    ("PUT", _G + "/editors/{editor_name}/models/{model_name}"): Level.FULL,
    ("PATCH", _G + "/editors/{editor_name}/models/{model_name}"): Level.FULL,
    ("DELETE", _G + "/editors/{editor_name}/models/{model_name}"): Level.FULL,
    ("GET", _P + "/tokens"): Level.FULL,
    ("POST", _P + "/tokens"): Level.FULL,
    ("DELETE", _P + "/tokens/{token_id}"): Level.FULL,
    ("PUT", _P + "/access/anonymous-level"): Level.FULL,
}


def _client(connection) -> Client:
    """Who sent the request (set by the route check)."""
    return connection.state.client


def _refuse_access(error: AccessError) -> HTTPException:
    return HTTPException(status_code=error.status, detail=error.message)


def generate_router(
    node_flow: NodeFlow,
    inspector_host: InspectorHost | None = None,
    capabilities: dict | None = None,
    plugins: list[dict] | None = None,
    env_settings: EnvSettings | None = None,
    access: Access | None = None,
):
    """``inspector_host``: None serves the inspector endpoint disabled.
    ``access``: None lets every client do everything (no token list)."""
    if inspector_host is None:
        inspector_host = InspectorHost(node_flow, enabled=False)
    if access is None:
        access = Access(None)
    router = checked_router(route_check(access, node_flow.is_visible, ROUTE_LEVELS), prefix=_P)

    # -- Values: what a client may send or read as often as values change (a slider, an app
    # that reads outputs). Written first: a request is matched against the routes in the
    # order they are written, and each route ahead of it adds to its time --

    @router.patch("/graphs/{graph_name}/nodes/{node_name}/properties")
    async def patch_graphs_graph_nodes_node_properties(
        graph_name: str, node_name: str, properties: dict[str, PropertyDataType]
    ):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        node = graph.get_node(node_name)
        if node is None:
            raise HTTPException(status_code=404, detail="Node not found")

        try:
            node.set_properties(properties)
        except Exception as e:
            stack_trace = traceback.format_exc()
            print(stack_trace)

            raise HTTPException(status_code=400, detail=str(e))

        # Configuration contract: the set_properties caller owns the commit.
        graph.flush_outputs()

    @router.patch("/graphs/{graph_name}/properties")
    async def patch_graphs_graph_properties(
        graph_name: str, properties: dict[str, PropertyDataType], request: Request
    ):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        try:
            graph.set_properties(properties)
        except Exception as e:
            if _client(request).level is Level.FULL:
                raise HTTPException(status_code=400, detail=str(e))
            # A node's own text may name what is inside the graph: kept in the log
            logger.warning(f"Graph {graph_name!r} did not take its properties: {e}")
            raise HTTPException(status_code=400, detail="The graph did not take the properties") from None

        # Configuration contract: the set_properties caller owns the commit
        # (GraphPropertiesChanged no longer flushes from its callback).
        graph.flush_outputs()

    @router.get("/graphs/{graph_name}/outputs/{output_name}/values")
    async def get_graphs_graph_outputs_output_values(graph_name: str, output_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        port = graph.outputs.get(output_name)
        if port is None:
            raise HTTPException(status_code=404, detail="Output not found")

        values = port.current_values
        if values is None:
            return Response(content=b"", media_type="application/octet-stream")

        bytes_to_send = port_values_to_bytes(values, port.value_type_list, bytearray())
        return Response(
            content=bytes(bytes_to_send), media_type="application/octet-stream"
        )

    @router.get("/capabilities")
    async def get_capabilities() -> dict:
        """What this engine offers, so clients can enable features by capability."""
        return {**(capabilities or {}), "access": {"id": access.id, "anonymous_level": access.anonymous_level.label}}

    # -- Access: who the client is, and the tokens (docs: "Access") --

    @router.get("/tokens/me")
    async def get_tokens_me(request: Request) -> dict:
        client = _client(request)
        token = client.token
        return {
            "level": client.level.label,
            "id": token.id if token is not None else None,
            "name": token.name if token is not None else None,
            "rejected": client.rejected,
        }

    @router.get("/tokens")
    async def get_tokens() -> list[dict]:
        return access.tokens()

    @router.post("/tokens")
    async def post_tokens(name: str = Body(...), level: str = Body(...)) -> dict:
        """Issue a token. Its value is in this answer only: the engine keeps its hash."""
        try:
            record, token = await access.issue(name, Level.parse(level))
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e)) from None
        except AccessError as e:
            raise _refuse_access(e) from None
        return {**record.public(), "token": token}

    @router.delete("/tokens/{token_id}")
    async def delete_tokens_token(token_id: str):
        try:
            if not await access.revoke(token_id):
                raise HTTPException(status_code=404, detail="No such token")
        except AccessError as e:
            raise _refuse_access(e) from None

    @router.put("/access/anonymous-level")
    async def put_access_anonymous_level(level: str = Body(..., embed=True)) -> dict:
        """What a client without a token may do (never more than the start allowed)."""
        try:
            await access.set_anonymous_level(Level.parse(level))
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e)) from None
        except AccessError as e:
            raise _refuse_access(e) from None
        return {"anonymous_level": access.anonymous_level.label}

    @router.get("/plugins")
    async def get_plugins() -> list[dict]:
        """Loaded plugins and where their static folders are served."""
        return plugins or []

    # -- Environment values (names and status only; values never leave) --

    def _env_settings() -> EnvSettings:
        if env_settings is None:
            raise HTTPException(status_code=404, detail="Environment settings are not available")
        return env_settings

    def _unlocated(text: str, client: Client) -> str:
        """Below full, the environment file is named, not located (its folder may name the OS user)."""
        path = _env_settings().path
        if client.level is Level.FULL or path is None:
            return text
        return text.replace(str(path), path.name)

    def _env_status(status: dict, client: Client) -> dict:
        """The status as this client may see it: below full, where a hidden graph declares a name is left
        out, and the file is named, not located; below use, nothing is writable (its level cannot write)."""
        if client.level is Level.FULL:
            return status
        if status["file"] is not None:
            status["file"] = _unlocated(status["file"], client)
        may_write = client.level >= Level.USE
        if not may_write:
            status["writable"] = False
        for item in status["items"]:
            item["declared_by"] = [by for by in item["declared_by"] if node_flow.is_visible(by.split("/", 1)[0])]
            if not may_write and item["writable"]:
                item["writable"] = False
                item["reason"] = "Changing it needs the access level use"
            if "reason" in item:
                item["reason"] = _unlocated(item["reason"], client)
        return status

    @router.get("/env")
    async def get_env(request: Request) -> dict:
        return _env_status(_env_settings().status(declared_env(node_flow)), _client(request))

    # One write at a time: each reads the file, changes a line and replaces it
    env_lock = asyncio.Lock()

    async def _write_env(name: str, value: str | None, client: Client) -> dict:
        settings = _env_settings()
        declared = declared_env(node_flow)  # reads the graphs: on the loop
        async with env_lock:
            try:
                path = settings.require_write(name, value, declared)
                # File I/O (with fsync) in a thread, off the event loop
                await asyncio.to_thread(env_file.write_value, path, name, value)
            except EnvSettingError as e:
                raise HTTPException(status_code=e.status_code, detail=_unlocated(e.message, client)) from None
            except env_file.EnvFileError as e:
                raise HTTPException(status_code=409, detail=_unlocated(str(e), client)) from None
            settings.apply_write(name, value)
        return _env_status(settings.status(declared), client)

    @router.put("/env/{name}")
    async def put_env(name: str, request: Request) -> dict:
        # Parsed by hand: FastAPI's validation errors echo the request body,
        # which would send the value back (and into any proxy's logs).
        try:
            body = await request.json()
        except Exception:
            body = None
        value = body.get("value") if isinstance(body, dict) else None
        if not isinstance(value, str):
            raise HTTPException(status_code=400, detail='Send a JSON object {"value": "..."}')
        return await _write_env(name, value, _client(request))

    @router.delete("/env/{name}")
    async def delete_env(name: str, request: Request) -> dict:
        return await _write_env(name, None, _client(request))

    @router.websocket("/graphs/{graph_name}/inspector/ws")
    async def websocket_graphs_graph_inspector_ws(websocket: WebSocket, graph_name: str):
        with access.connection(websocket, _client(websocket), graph_name):
            await inspector_host.handle(websocket, graph_name)

    @router.post("/graphs")
    async def post_graphs():
        return {"status": "ok"}

    @router.get("/graphs")
    async def get_graphs(request: Request) -> list[str]:
        if _client(request).level is Level.FULL:
            return list(node_flow.graph_names)
        return [name for name in node_flow.graph_names if node_flow.is_visible(name)]

    # -- Graphs while the engine runs: what runs now, and the startup list --

    def _refuse(error: GraphOperationError) -> HTTPException:
        return HTTPException(status_code=error.status, detail={"message": error.message, "details": error.details})

    @router.get("/flow")
    async def get_flow(request: Request) -> dict:
        """Every graph of the flow: running, stopping, stopped or failed, and whether it is on the startup list.

        Below full: the visible graphs only, without errors and operations (they name nodes).
        """
        status = node_flow.status()
        if _client(request).level is Level.FULL:
            return status
        graphs = [
            {"name": g["name"], "state": g["state"], "startup": g["startup"], "error": None, "operation": None}
            for g in status["graphs"]
            if node_flow.is_visible(g["name"])
        ]
        return {**status, "graphs": graphs}

    @router.put("/graphs/{graph_name}/hidden")
    async def put_graphs_graph_hidden(graph_name: str, hidden: bool = Body(..., embed=True)) -> dict:
        """Hide a graph (only full clients see inside it), or show it."""
        try:
            node_flow.set_hidden(graph_name, hidden)
        except GraphOperationError as e:
            raise _refuse(e) from None
        if hidden:
            access.close_connections(lambda client, graph: graph == graph_name and client.level < Level.FULL)
        return {"name": graph_name, "hidden": hidden}

    @router.put("/flow/startup")
    async def put_flow_startup(graphs: list[str] = Body(..., embed=True)) -> dict:
        """Replace the list of graphs loaded when the engine starts. What runs now does not change."""
        try:
            await node_flow.set_startup_graphs(graphs)
        except GraphOperationError as e:
            raise _refuse(e) from None
        return node_flow.status()

    @router.get("/graphs/{graph_name}/definition")
    async def get_graphs_graph_definition(graph_name: str) -> dict:
        try:
            return node_flow.graph_definition(graph_name)
        except GraphOperationError as e:
            raise _refuse(e) from None

    @router.put("/graphs/{graph_name}/definition")
    async def put_graphs_graph_definition(
        graph_name: str,
        definition: dict = Body(...),
        base_revision: str | None = Body(None),
        editor_models: dict[str, dict[str, Any]] | None = Body(None),
        validate_only: bool = Body(False),
        start: bool = Body(True),
    ) -> dict:
        """Give the graph a definition (a new graph, or another definition for it).

        Validated first; with ``validate_only`` nothing else is done.
        ``base_revision``: the revision the definition was made from.
        """
        try:
            return await node_flow.put_graph_definition(
                graph_name, definition, base_revision=base_revision, editor_models=editor_models,
                validate_only=validate_only, start=start,
            )
        except GraphOperationError as e:
            raise _refuse(e) from None

    @router.post("/graphs/{graph_name}/start")
    async def post_graphs_graph_start(graph_name: str) -> dict:
        try:
            await node_flow.start_graph(graph_name)
        except GraphOperationError as e:
            raise _refuse(e) from None
        return node_flow.status()

    @router.post("/graphs/{graph_name}/stop")
    async def post_graphs_graph_stop(graph_name: str) -> dict:
        try:
            await node_flow.stop_graph(graph_name)
        except GraphOperationError as e:
            raise _refuse(e) from None
        return node_flow.status()

    @router.get("/graphs/{graph_name}/nodes")
    async def get_graphs_graph_nodes(graph_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        return list(graph.get_node_names())

    @router.post("/graphs/{graph_name}/nodes")
    async def post_graphs_graph_nodes(
        graph_name: str, request: protocol_model.CreateNodeRequest
    ) -> protocol_model.NodeModel:
        try:
            node = await node_flow.add_node(
                graph_name, request.type, request.preferred_name, request.properties
            )
        except GraphOperationError as e:
            raise HTTPException(status_code=e.status, detail=e.message) from None

        return protocol_model.NodeModel(
            name=node.name,
            type=node.type,
            properties=node.properties,
            inputs=[
                protocol_model.InputPortModel(
                    name=port.name,
                    values=[
                        protocol_model.InputPortValueModel(
                            type=value_type.name, name=name, dispatch_flag=flag
                        )
                        for name, value_type, flag in zip(
                            port.value_name_list,
                            port.value_type_list,
                            port.dispatch_flags,
                        )
                    ],
                )
                for port in node.inputs.values()
            ],
            outputs=[
                protocol_model.OutputPortModel(
                    name=port.name,
                    values=[
                        protocol_model.OutputPortValueModel(
                            type=value_type.name, name=name
                        )
                        for name, value_type in zip(
                            port.value_name_list, port.value_type_list
                        )
                    ],
                )
                for port in node.outputs.values()
            ],
        )

    @router.get("/graphs/{graph_name}/nodes/{node_name}")
    async def get_graphs_graph_nodes_node(graph_name: str, node_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        node = graph.get_node(node_name)
        if node is None:
            raise HTTPException(status_code=404, detail="Node not found")

        # Build property_groups from node's internal state
        groups_list: list[protocol_model.PropertyGroupModel] = []
        seen: set[int] = set()
        for pg in node._property_group_by_key.values():
            pg_id = id(pg)
            if pg_id not in seen:
                seen.add(pg_id)
                groups_list.append(protocol_model.PropertyGroupModel(
                    keys=pg.keys, dispatch_flags=pg.dispatch_flags
                ))

        return protocol_model.NodeModel(
            name=node.name,
            type=node.type,
            properties=node.properties,
            inputs=[
                protocol_model.InputPortModel(
                    name=port.name,
                    values=[
                        protocol_model.InputPortValueModel(
                            type=value_type.name, name=name, dispatch_flag=flag
                        )
                        for name, value_type, flag in zip(
                            port.value_name_list,
                            port.value_type_list,
                            port.dispatch_flags,
                        )
                    ],
                )
                for port in node.inputs.values()
            ],
            outputs=[
                protocol_model.OutputPortModel(
                    name=port.name,
                    values=[
                        protocol_model.OutputPortValueModel(
                            type=value_type.name, name=name
                        )
                        for name, value_type in zip(
                            port.value_name_list, port.value_type_list
                        )
                    ],
                )
                for port in node.outputs.values()
            ],
            property_groups=groups_list,
        )

    @router.delete("/graphs/{graph_name}/nodes/{node_name}")
    async def delete_graphs_graph_nodes_node(graph_name: str, node_name: str):
        try:
            await node_flow.remove_node(graph_name, node_name)
        except GraphOperationError as e:
            raise HTTPException(status_code=e.status, detail=e.message) from None

    @router.get("/graphs/{graph_name}/nodes/{node_name}/properties")
    async def get_graphs_graph_nodes_node_properties(
        graph_name: str, node_name: str
    ) -> dict[str, PropertyDataType]:
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        node = graph.get_node(node_name)
        if node is None:
            raise HTTPException(status_code=404, detail="Node not found")

        return node.properties

    @router.patch("/graphs/{graph_name}/nodes/{node_name}/property-groups")
    async def patch_graphs_graph_nodes_node_property_groups(
        graph_name: str,
        node_name: str,
        body: protocol_model.PatchPropertyGroupsModel = Body(...),
    ):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        node = graph.get_node(node_name)
        if node is None:
            raise HTTPException(status_code=404, detail="Node not found")

        node.set_property_groups([
            {"keys": pg.keys, "dispatch_flags": pg.dispatch_flags}
            for pg in body.property_groups
        ])
        graph.notify_node_updated(node)

    @router.patch("/graphs/{graph_name}/nodes/{node_name}/inputs/{input_name}")
    async def patch_graphs_graph_nodes_node_inputs_input(
        graph_name: str,
        node_name: str,
        input_name: str,
        input_model: protocol_model.PatchInputPortModel = Body(...),
    ):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")
        node = graph.get_node(node_name)
        if node is None:
            raise HTTPException(status_code=404, detail="Node not found")

        input_port = node.inputs.get(input_name)
        if input_port is None:
            raise HTTPException(status_code=404, detail="Input not found")

        if input_model.values is not None:
            for i, value in enumerate(input_model.values):
                if value.dispatch_flag is not None:
                    input_port.dispatch_flags[i] = value.dispatch_flag

        graph.notify_node_updated(node)

    @router.get("/graphs/{graph_name}/properties")
    async def get_graphs_graph_properties(
        graph_name: str,
    ) -> dict[str, PropertyDataType]:
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        return graph.properties

    @router.get("/graphs/{graph_name}/inputs")
    async def get_graphs_graph_inputs(graph_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        return [
            protocol_model.InputPortModel(
                name=port.name,
                values=[
                    protocol_model.InputPortValueModel(
                        type=value_type.name, name=name, dispatch_flag=flag
                    )
                    for name, value_type, flag in zip(
                        port.value_name_list, port.value_type_list, port.dispatch_flags
                    )
                ],
            )
            for port in graph.inputs.values()
        ]

    @router.post("/graphs/{graph_name}/inputs")
    async def post_graphs_graph_inputs(
        graph_name: str, port_model: protocol_model.InputPortModel
    ):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        try:
            input_port = StaticTypeInputPort(
                port_model.name,
                [name_to_port_value_type(value.type) for value in port_model.values],
            )
            graph.add_input_port(input_port)
        except Exception as e:
            raise HTTPException(status_code=400, detail=str(e))

        return port_model

    @router.delete("/graphs/{graph_name}/inputs/{input_name}")
    async def delete_graphs_graph_inputs_input_name(graph_name: str, input_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        if input_name not in graph.inputs:
            raise HTTPException(status_code=404, detail="Input not found")

        graph.remove_input_port(input_name)

    @router.get("/graphs/{graph_name}/outputs")
    async def get_graphs_graph_outputs(graph_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        return [
            protocol_model.OutputPortModel(
                name=port.name,
                values=[
                    protocol_model.OutputPortValueModel(name=name, type=value_type.name)
                    for name, value_type in zip(
                        port.value_name_list, port.value_type_list
                    )
                ],
            )
            for port in graph.outputs.values()
        ]

    @router.post("/graphs/{graph_name}/outputs")
    async def post_graphs_graph_outputs(
        graph_name: str, port_model: protocol_model.OutputPortModel
    ):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        try:
            output_port = StaticTypeOutputPort(
                port_model.name,
                [name_to_port_value_type(value.type) for value in port_model.values],
            )
            graph.add_output_port(output_port)
        except Exception as e:
            raise HTTPException(status_code=400, detail=str(e))

        return protocol_model.OutputPortModel(
            name=port_model.name,
            values=[
                protocol_model.OutputPortValueModel(type=value_type.name, name=name)
                for name, value_type in zip(
                    output_port.value_name_list, output_port.value_type_list
                )
            ],
        )

    @router.delete("/graphs/{graph_name}/outputs/{output_name}")
    async def delete_graphs_graph_outputs_output_name(
        graph_name: str, output_name: str
    ):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        if output_name not in graph.outputs:
            raise HTTPException(status_code=404, detail="Output not found")

        graph.remove_output_port(output_name)

    @router.get("/graphs/{graph_name}/edges")
    async def get_graphs_graph_edges(graph_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        return [
            protocol_model.EdgeModel(source=s, target=t, valid=edge.valid)
            for (s, t), edge in graph._edges.items()
        ]

    @router.post("/graphs/{graph_name}/edges")
    async def post_graphs_graph_edges(graph_name: str, edge: protocol_model.EdgeModel):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        try:
            source_node_name, source_port_name = edge.source.split(".", 1)
            target_node_name, target_port_name = edge.target.split(".", 1)
            # print(f"{edge.source} -> {edge.target}")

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
            else:
                raise HTTPException(status_code=400, detail="Invalid edge")

        except Exception as e:
            raise HTTPException(status_code=400, detail=str(e))

    @router.delete("/graphs/{graph_name}/edges/{edge_key}")
    async def delete_graphs_graph_edges_edge_key(graph_name: str, edge_key: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")

        try:
            source, target = edge_key.split("-")
        except Exception as e:
            raise HTTPException(status_code=400, detail=str(e))

        if (source, target) not in graph.get_edges():
            raise HTTPException(status_code=404, detail="Edge not found")

        try:
            source_node_name, source_port_name = source.split(".", 1)
            target_node_name, target_port_name = target.split(".", 1)

            if source_node_name == "" and target_node_name != "":
                graph.disconnect_input_to_node(
                    source_port_name, target_node_name, target_port_name
                )
            elif source_node_name != "" and target_node_name == "":
                graph.disconnect_node_to_output(
                    source_node_name, source_port_name, target_port_name
                )
            elif source_node_name != "" and target_node_name != "":
                graph.disconnect_nodes(
                    source_node_name,
                    source_port_name,
                    target_node_name,
                    target_port_name,
                )
        except Exception as e:
            traceback.print_exc()
            raise HTTPException(status_code=400, detail=str(e))

    @router.websocket("/graphs/{graph_name}/endpoint/ws")
    async def websocket_graphs_graph_endpoint_ws(websocket: WebSocket, graph_name: str):
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            await websocket.close()
            return

        with access.connection(websocket, _client(websocket), graph_name):
            await graph.handle_websocket_endpoint(websocket)

    # -- Editor models: what an editor keeps with a graph (its layout); the engine stores them as they are --

    async def _on_editor_model(graph_name: str, operation):
        """``operation(graph)`` on the graph's editor model; 404 without the graph, 400 for a bad name."""
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")
        try:
            return await operation(graph)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from None

    @router.get("/graphs/{graph_name}/editors/{editor_name}/models/{model_name}")
    async def get_graphs_graph_editors_editor_models_model(
        graph_name: str, editor_name: str, model_name: str, query: str
    ):
        return await _on_editor_model(graph_name, lambda g: g.get_editor_model_value(editor_name, model_name, query))

    @router.put("/graphs/{graph_name}/editors/{editor_name}/models/{model_name}")
    async def put_graphs_graph_editors_editor_models_model(
        graph_name: str, editor_name: str, model_name: str, query: str, value: Any = Body(...)
    ):
        await _on_editor_model(graph_name, lambda g: g.put_editor_model_value(editor_name, model_name, query, value))

    @router.patch("/graphs/{graph_name}/editors/{editor_name}/models/{model_name}")
    async def patch_graphs_graph_editors_editor_models_model(
        graph_name: str, editor_name: str, model_name: str, query: str, value: Any = Body(...)
    ):
        await _on_editor_model(graph_name, lambda g: g.patch_editor_model_value(editor_name, model_name, query, value))

    @router.delete("/graphs/{graph_name}/editors/{editor_name}/models/{model_name}")
    async def delete_graphs_graph_editors_editor_models_model(
        graph_name: str, editor_name: str, model_name: str, query: str
    ):
        await _on_editor_model(graph_name, lambda g: g.delete_editor_model_value(editor_name, model_name, query))

    @router.get("/catalog/nodes")
    async def get_catalog_nodes():
        return catalog(node_flow.node_registry)

    # -- Data file access --

    def _get_data_storage(graph_name: str) -> DataStorage:
        graph = node_flow.get_graph(graph_name)
        if graph is None:
            raise HTTPException(status_code=404, detail="Graph not found")
        storage = graph.data_storage
        if storage is None:
            raise HTTPException(
                status_code=404, detail="Graph has no persist storage"
            )
        return storage

    def _validate_or_400(storage: DataStorage, file_path: str, *, writable: bool = False):
        try:
            return storage.validate_path(file_path, writable=writable)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @router.get("/graphs/{graph_name}/data/{file_path:path}")
    @router.get("/graphs/{graph_name}/data/")
    async def get_graphs_graph_data(
        request: Request, graph_name: str, file_path: str = ""
    ):
        storage = _get_data_storage(graph_name)
        target = _validate_or_400(storage, file_path)

        if await asyncio.to_thread(target.is_dir):
            return await asyncio.to_thread(storage.list_directory, target, file_path)

        if await asyncio.to_thread(target.is_file):
            if "raw" in request.query_params:
                # A file of the data folder is content, not a page of the engine: a browser that
                # shows it runs no script of it on the engine's origin
                return FileResponse(target, filename=target.name, headers=_FILE_HEADERS)
            return await asyncio.to_thread(
                storage.get_file_info, target, graph_name, file_path
            )

        raise HTTPException(status_code=404, detail="Not found")

    @router.post("/graphs/{graph_name}/data-links")
    async def post_graphs_graph_data_links(
        graph_name: str, request: Request, path: str = Body(...), seconds: float = Body(3600)
    ) -> dict:
        """A link that opens ``path`` without a header, until it expires (at most a day).

        ``path``: a file, or a folder ending in "/" (what is below it opens too, so a
        page's relative links work). For browsers' loads that cannot carry a token
        (images, video, a new tab); a client without a token reads the data routes.
        """
        _validate_or_400(_get_data_storage(graph_name), path)
        try:
            link = access.data_link(_client(request), graph_name, path, seconds)
        except AccessError as e:
            raise _refuse_access(e) from None
        return {"url": f"{_P}/data-links/{link}/{path}"}

    @router.get("/data-links/{link}/{file_path:path}")
    async def get_data_links_link(link: str, file_path: str):
        try:
            client, graph_name, base = access.open_data_link(link)
        except AccessError as e:
            raise _refuse_access(e) from None
        inside = file_path == base or ((base == "" or base.endswith("/")) and file_path.startswith(base))
        if not inside:
            raise HTTPException(status_code=403, detail="Not under the data link's path")
        if client.level < Level.FULL and not node_flow.is_visible(graph_name):
            raise HTTPException(status_code=403, detail="This graph is hidden")
        target = _validate_or_400(_get_data_storage(graph_name), file_path)
        if not await asyncio.to_thread(target.is_file):
            raise HTTPException(status_code=404, detail="Not found")
        return FileResponse(target, filename=target.name, headers=_LINK_FILE_HEADERS)

    @router.delete("/graphs/{graph_name}/data/{file_path:path}")
    async def delete_graphs_graph_data(
        graph_name: str,
        file_path: str,
        recursive: bool = False,
        upload_id: str | None = None,
    ):
        storage = _get_data_storage(graph_name)

        if upload_id is not None:
            found = await asyncio.to_thread(storage.abort_upload, upload_id)
            if not found:
                raise HTTPException(
                    status_code=410, detail="Upload session not found"
                )
            return Response(status_code=204)

        target = _validate_or_400(storage, file_path, writable=True)

        if not await asyncio.to_thread(target.exists):
            raise HTTPException(status_code=404, detail="Not found")

        if await asyncio.to_thread(target.is_dir):
            if not recursive:
                has_children = await asyncio.to_thread(
                    lambda: any(target.iterdir())
                )
                if has_children:
                    raise HTTPException(
                        status_code=409,
                        detail="Directory not empty; pass ?recursive=true",
                    )

        try:
            trash_target = await asyncio.to_thread(storage.trash_move, target)
        except PermissionError as e:
            if storage.readonly:
                raise HTTPException(status_code=403, detail=str(e))
            raise HTTPException(status_code=409, detail="File is in use")
        except OSError as e:
            if e.errno == errno.EXDEV:
                raise HTTPException(
                    status_code=409,
                    detail="Cannot delete: target is on a different filesystem from data root",
                )
            raise HTTPException(status_code=500, detail=f"I/O error: {e}")

        asyncio.create_task(
            asyncio.to_thread(purge_trash_entry, trash_target)
        )
        return Response(status_code=204)

    @router.put("/graphs/{graph_name}/data/{file_path:path}")
    async def put_graphs_graph_data(
        request: Request,
        graph_name: str,
        file_path: str,
        overwrite: bool = False,
        type: str | None = None,
        upload_id: str | None = None,
        offset: int | None = None,
    ):
        storage = _get_data_storage(graph_name)

        # --- Resumable chunk upload ---
        if upload_id is not None and offset is not None:
            body = await request.body()
            try:
                new_size = await asyncio.to_thread(
                    storage.write_chunk, upload_id, offset, body
                )
            except FileNotFoundError:
                raise HTTPException(
                    status_code=410, detail="Upload session not found"
                )
            except ValueError as e:
                msg = str(e)
                if msg.startswith("Chunk too large"):
                    raise HTTPException(status_code=413, detail=msg)
                raise HTTPException(status_code=409, detail=msg)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            return {"received_offset": new_size}

        target = _validate_or_400(storage, file_path, writable=True)

        # --- Folder create ---
        if type == "directory":
            try:
                result = await asyncio.to_thread(storage.create_directory, target)
            except FileExistsError as e:
                raise HTTPException(status_code=409, detail=str(e))
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            return JSONResponse(content=result, status_code=201)

        # --- Single file upload (multipart) ---
        form = await request.form()
        try:
            upload_file = form.get("file")
            if upload_file is None or not hasattr(upload_file, "file"):
                raise HTTPException(status_code=400, detail="file field required")

            try:
                result, is_overwrite = await asyncio.to_thread(
                    storage.write_file_atomic,
                    target,
                    upload_file.file,
                    overwrite=overwrite,
                )
            except IsADirectoryError as e:
                raise HTTPException(status_code=409, detail=str(e))
            except FileExistsError as e:
                raise HTTPException(status_code=409, detail=str(e))
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))

            status_code = 200 if is_overwrite else 201
            return JSONResponse(content=result, status_code=status_code)
        finally:
            await form.close()

    @router.post("/graphs/{graph_name}/data/{file_path:path}")
    async def post_graphs_graph_data(
        request: Request,
        graph_name: str,
        file_path: str,
        upload: str | None = None,
        upload_id: str | None = None,
        overwrite: bool = False,
    ):
        storage = _get_data_storage(graph_name)

        if upload == "init":
            target = _validate_or_400(storage, file_path, writable=True)
            body_json = await request.json()
            size = body_json.get("size")
            if not isinstance(size, int) or size < 0:
                raise HTTPException(
                    status_code=400,
                    detail="size must be a non-negative integer",
                )
            try:
                result = await asyncio.to_thread(
                    storage.init_resumable, target, file_path, size, overwrite
                )
            except IsADirectoryError as e:
                raise HTTPException(status_code=409, detail=str(e))
            except FileExistsError as e:
                raise HTTPException(status_code=409, detail=str(e))
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            return JSONResponse(content=result, status_code=201)

        elif upload == "complete" and upload_id is not None:
            try:
                result, is_overwrite = await asyncio.to_thread(
                    storage.complete_resumable, upload_id
                )
            except FileNotFoundError:
                raise HTTPException(
                    status_code=410, detail="Upload session not found"
                )
            except ValueError as e:
                raise HTTPException(status_code=409, detail=str(e))
            except FileExistsError as e:
                raise HTTPException(status_code=409, detail=str(e))
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            status_code = 200 if is_overwrite else 201
            return JSONResponse(content=result, status_code=status_code)

        raise HTTPException(status_code=400, detail="Invalid request")

    @router.head("/graphs/{graph_name}/data/{file_path:path}")
    @router.head("/graphs/{graph_name}/data/")
    async def head_graphs_graph_data(
        graph_name: str, file_path: str = "", upload_id: str | None = None
    ):
        storage = _get_data_storage(graph_name)

        if upload_id is not None:
            offset = await asyncio.to_thread(storage.get_upload_offset, upload_id)
            if offset is None:
                raise HTTPException(
                    status_code=410, detail="Upload session not found"
                )
            return Response(
                status_code=200,
                headers={"X-Upload-Offset": str(offset)},
            )

        target = _validate_or_400(storage, file_path)
        if not await asyncio.to_thread(target.exists):
            raise HTTPException(status_code=404, detail="Not found")
        return Response(status_code=200)

    return router
