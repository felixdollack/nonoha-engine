# AGENTS.md — nonoha-engine

AI agent guide for developing custom nodes, plugins, and apps with nonoha-engine.

## Overview

nonoha-engine is a visual node-based data processing engine. Data flows through directed graphs of nodes as **numpy arrays with batch dimensions**. The engine exposes REST and WebSocket APIs.

## Quick Start Commands

```bash
# Run engine (built-in nodes only)
uv run main.py --vnf flows/default.vnf

# Run engine with template (plugins + sample app)
uv run main.py --vnf templates/default/flows/default.vnf --plugins ./templates/default/plugins

# Install dependencies
uv sync

# Run tests (as CI does: a text open() without encoding="utf-8" fails)
PYTHONWARNDEFAULTENCODING=1 uv run pytest tests -s

# Generate node catalog (JSON)
uv run main.py catalog
```

Editor: `http://localhost:8000/editor?engine-uri=localhost:8000`
(requires an `editor_html/` build next to `main.py`; not included in this repository)
Custom App: `http://localhost:8000/app`

## Critical Rules

1. **All data flows as numpy arrays with batch dimension** — scalar `5.0` → `np.array([5.0])` shape `(1,)`
2. **`dispatch()` values must include batch dimension** — if port type is `f32[N]` (ndim=1), dispatched array must be shape `(batch, N)` i.e. ndim=2. Add `[np.newaxis]` to prepend batch dim. This is auto-validated during `pytest` via the `nonoha_core._testing` plugin.
3. **Dispatched values are valid during the dispatch only** — a sender may reuse its output buffer every dispatch (write with `out=` into arrays allocated once); a node that keeps a received value past its callback must copy it (`values[0].copy()`)
4. **`__init__()` must be side-effect-free** — no asyncio, no I/O, no network. Use `activate()` for runtime
5. **Port names cannot contain**: `.` (dot), `-` (hyphen), `$` (dollar) — reserved delimiters
6. **Always call `notify_node_updated()`** after modifying ports in `set_properties()`
7. **Python 3.11 only** — 3.12+ is not supported
8. **Use `catalog` subcommand to discover nodes** — do NOT scan source files manually
9. **Declare every property in `PROPERTIES`** with `description`, `data_type` and `default_value` — the property then gets an input port `@name` that other nodes can set. Types: real `f64`, integer `i32`, `bool`, text `str`. Never add a property only with `self.properties[...] = ...` in `__init__`

## Node Catalog

To see all available nodes (built-in + plugins), use the catalog subcommand:

```bash
# Output full catalog as JSON (no server needed)
uv run main.py --plugins ./templates/default/plugins catalog

# Or via REST API when engine is running
# GET http://localhost:8000/node-flow/catalog/nodes
```

The catalog includes node type, description, category, input/output ports with types, and properties with defaults. Always use this instead of reading node source files.

Important: the `-o` flag is required (output to file, not stdout):
```bash
uv run main.py --plugins ./templates/default/plugins catalog -o catalog.json
```

## Common Pitfalls

- **Clock node requires `enabled=true`** to start emitting time values. It does NOT auto-start. You must send `true` to its `enabled` input port (e.g., via a graph input connected from the app, or a RealNumberValue node).
- **Times are f64** (Clock, TickClock, SystemTime): a float32 time is coarser than a sample after hours at 600 Hz (about a minute at 192 kHz). Declare time inputs as f64: f32 senders still connect to them, but an f64 sender cannot connect to an f32 input.
- **Stopping the engine**: Send `quit` to the engine's stdin for graceful shutdown. When running in background, use a named pipe:

```bash
# Start with named pipe (allows graceful shutdown)
mkfifo /tmp/engine_stdin
cat /tmp/engine_stdin | uv run main.py --vnf flows/default.vnf &

# Graceful stop
echo "quit" > /tmp/engine_stdin

# Fallback (Windows): pkill does not work for native python.exe.
# Find PID then force kill:
netstat -ano | findstr ":8000" | findstr "LISTEN"
taskkill //PID <PID> //F
```
- **nonoha-client-js method names**: `addOutputCallback()` (not `onOutput`), `addClosedCallback()` (not `onClosed`), `dispatchInput()` (not `sendInput`). Check the nonoha-client-js source (`graph-client.ts`) for the exact API.

## Plugin Structure

```
plugins/
├── manifest.json                 # Plugin registry
└── my-plugin/                    # Plugin directory (hyphens)
    ├── pyproject.toml            # Package metadata
    └── my_plugin/                # Python package (underscores)
        ├── __init__.py           # register_nodes(registry) — REQUIRED
        ├── nodes.py              # Node implementations
        └── static/               # Optional web files (package data) — see "Plugin Static Files"
            └── views/            # e.g. views for editors and apps (see the workspace's AGENTS.md)
```

### manifest.json

```json
{
  "plugins": [
    {"name": "my_plugin", "enabled": true}
  ]
}
```

### pyproject.toml

```toml
[project]
name = "my-plugin"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = ["numpy"]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["my_plugin"]

[tool.hatch.metadata]
allow-direct-references = true
```

### __init__.py

```python
from nonoha_core.node_registry import NodeRegistry
from .nodes import MyNode

def register_nodes(registry: NodeRegistry):
    registry.register_node("MyNode", MyNode)

# Optional: cleanup on shutdown
async def finalize():
    pass
```

Optional: `register_portable_nodes(registry)` registers only the nodes that
need no devices or desktop-only modules (no camera, audio device, ...). An
embedded runtime (mobile, no FastAPI) calls it instead of `register_nodes`.
Keep heavy or device imports out of the package's `__init__` top level.

## Plugin Static Files (static/)

A plugin can ship web files (e.g. views that editors and apps show) in a
`static/` folder inside its Python package (package data): it goes wherever
the package goes, so a plugin loaded from its folder, installed in
site-packages or built into an app serves the same files, found next to its
module (`importlib.resources`). Wheels contain it; a plugin that wants
leaner wheels for runtimes without a browser (mobile) can exclude it in its
own build settings. A builder that bundles plugins as code (an app built
with PyInstaller) adds each package's `static/` as data next to the module.

The engine serves the folder read-only at `/plugins/{plugin_id}/static/` (JS
as `text/javascript`, `nosniff`, revalidated on every load) and lists it in
`GET /node-flow/plugins` with a revision `rev` taken when the engine starts
(for cache-busting URLs). The engine and Python code never look inside:
ports stay plain arrays.

What the files mean belongs to the hosts that load them. For views, see
"Custom Views" in the workspace's AGENTS.md (from the workspace template).

## Inspector (port monitoring)

The engine samples port values for monitoring without changing the graph:
`WS /node-flow/graphs/{graph}/inspector/ws` (implementation:
`nonoha_core.inspection`, protocol 1). The editor uses it for port
activity, peek, in-node previews and dashed connections.

- Costs nothing while nobody watches; latest value only, never a queue.
- A sample is taken during a dispatch, a tick before it is due and only when
  it can be sent (credit left, budget for a frame its size): what it shows
  was dispatched even when the sender reuses its buffer, and a dispatch
  between samples copies nothing. A value that waited longer than its
  interval is taken again, not sent. A new watch (and a snapshot) starts
  from the port's current value, which a sender writing into its buffer
  between dispatches can have changed. A frame's `t` is when its dispatch
  was taken.
- What a watch sends (the client's options; the first axis of a value is
  its batch: one item per dispatch for an image `(1, H, W, 3)`, many for an
  audio block `(512, channels)`):
  - `batch`: the last item, all items of the latest dispatch, the last N,
    or `since` (every item since the last sample; the frame flags a gap when
    some were lost)
  - `slice`, `cast` (complex values are sent as their magnitude)
  - `max_bytes`: one sample's data, every slot together (default 256 KiB,
    at most 4 MiB). Too many items: the newest that fit are kept. One item
    too large: the `auto_stride` dimensions are strided, every slot by one
    step (frames carry dimensions as u16: none over 65535). Still too large:
    nothing is sent, the client gets the error `too_large` once (until a
    sample fits again).
- Bounded: per-session byte budget (a frame that does not fit waits, smaller
  ones go on), at most 2 unacknowledged frames (a client that acknowledges
  nothing for 5 s is disconnected with close code 4408 and reconnects),
  intervals widen when sampling takes too much CPU, and it pauses itself
  when the event loop lags (resumes when it recovers, or on the client's
  `force_resume`; `pause`/`resume` only stop and restart one session's
  stream, e.g. a hidden tab: nothing is taken for it meanwhile).
- Sampled values can miss updates; values an app relies on go through
  `$output` ports.
- `--inspector on|off` (default on); `GET /node-flow/capabilities` reports
  `{"engine", "inspector": {"enabled", "protocol"}, "plugin_static", "env_settings"}`.
- Client: `NonohaClient.InspectorClient` (nonoha-client-js).

## Engine Root Layout

The folder of the app the engine runs in (its *root*) holds the files that
ship with it; each is found there unless an argument names it:

```
<root>/
  flows/default.vnf     --vnf
  editor_html/          --editor-html
  plugins/              --plugins (read when it holds a manifest.json)
```

The root is `RuntimeConfig.app_dir` when the launcher states it, else the
folder of the program that was started (`sys.argv[0]`). A launcher that can
be started by name from `PATH` (where `argv[0]` is a bare name) states it, so
the engine never reads flows or plugins from the current directory. The
`.env` is not part of the root (see below).

## Environment Values (API keys and per-machine settings)

Values that belong to a deployment, not to the graph: API keys, a provider
URL. The graph stores only the *name* (e.g. a property `api_key_env =
"GEMINI_API_KEY"`); the value comes from the machine.

```python
from nonoha_core import environment
from nonoha_core.node import EnvDoc, NodeDoc

class MyApiNode(BaseNode):
    @classmethod
    def describe(cls, properties=None):
        name = str((properties or {}).get("api_key_env") or "MY_API_KEY")
        return NodeDoc(
            description="...",
            env=(EnvDoc(name, "API key for My Service", "https://example.com/keys"),),
        )

    def _send(self):
        key = environment.get(str(self.properties["api_key_env"]) or "MY_API_KEY")
        if not key:
            ...  # report "MY_API_KEY is not set" on an error output; keep running
```

- **Read when used, never keep**: call `environment.get(name)` at the moment
  of use (each request, each reconnect). A value set while the engine runs
  then applies to the next request; there are no change notifications.
- **Declare** every name in `describe(properties)` (`NodeDoc.env`): the
  editor lists it, and the engine accepts values only for declared names.
- **Never** put a value in a property, a port, a log line or an error text
  (mask it: `message.replace(key, "***")`).
- Where values come from: a `.env` (loaded into `os.environ` at start;
  never published, exported or built), the OS environment (it wins over
  `.env`), and values set while running (the editor's Environment settings;
  `GET/PUT/DELETE /node-flow/env`, which never return values).
- Which `.env`: only the one the launcher names. `--env-file PATH`
  (`RuntimeConfig.env_file`): a workspace's `<workspace>/.env` (the
  launcher passes it; started by hand, add `--env-file .env`).
  `RuntimeConfig.app_id`: an app's per-user `.env`, never next to the
  executable:
  - Windows: `%LOCALAPPDATA%\nonoha\apps\<app_id>\.env`
  - macOS: `~/Library/Application Support/nonoha/apps/<app_id>/.env`
  - Linux and others: `~/.config/nonoha/apps/<app_id>/.env` (not
    `$XDG_CONFIG_HOME`: the place must not depend on how the app was
    started)

  Otherwise there is no `.env`. A file that cannot be read (not UTF-8, a
  folder) is reported and left untouched; the engine starts without it.
  `--readonly` never changes it.
- Names that steer processes or libraries (`PATH`, `*_PROXY`, `PYTHON*`,
  `SSL_*`, `NONOHA_*`, ...) cannot be written by clients; libraries' own
  settings (proxy, certificates, `OMP_NUM_THREADS`) belong in the OS
  environment or `.env` by hand. Settings read when numpy loads must be set
  in the OS environment.

### Per-machine property values

Whether a value differs per machine (a camera index, an audio device)
depends on the use case, so nodes do not decide it. Make it a **graph
property**, feed it to the node's `@property` port with a
`GraphPropertiesChanged` node, and let the app or host set the graph
property (`PATCH /node-flow/graphs/{graph}/properties`; the embedded runtime
uses `update_graph_properties`). A built app's or kiosk's graph.json is that
deployment's own copy.

## Access from Browsers and Other Machines

Without a token list, the engine lets anyone who reaches it do everything:
edit graphs and run code. With one (Access, below), a client needs a token.

- It refuses requests from other web sites (CSRF) and from rebound host
  names (DNS rebinding): `Origin` must be the same origin or loopback, or,
  when the engine listens on the network (`--host` not loopback), a
  private-network address or a `.local`/single-label name; only web origins
  (http, https, ws, wss) count, so browser extensions and webviews need
  `--allow-origin`. `Host` must be an IP address, `localhost`, a
  single-label or `.local` name, or this machine's name. Same-machine use,
  LAN use (`--host 0.0.0.0`), the dev editor on another port, SSH
  forwarding and VPN IPs need nothing.
- On loopback (the default `127.0.0.1`), pages served from the LAN (a
  captive portal, a router's admin page) are refused: through this
  machine's browser they could otherwise reach an engine nothing on the
  LAN can.
- Tunnels, VPN host names and company DNS names: `--allow-host NAME`
  (repeatable; `.example.com` also allows subdomains). Pages on other sites:
  `--allow-origin https://dash.example.com`. Built apps:
  `RuntimeConfig(allow_hosts=(...), allow_origins=(...))`.
- Data files are served (`?raw`) with `Content-Security-Policy: sandbox` and
  `X-Content-Type-Options: nosniff`: a file of the data folder shown in a
  browser runs no script on the engine's origin, where it could call the API.
- `--host 0.0.0.0` (or a public tunnel) lets anyone who reaches the port
  edit graphs and run code on this machine, unless the anonymous level is
  below `full` (Access).

## Access: tokens, levels and hidden graphs (1.3+)

Every request and WebSocket gets one of four levels, each with all of the one below:

| Level | What it may do |
| --- | --- |
| `none` | nothing (`401`) |
| `interact` | read what the flow offers and exchange values with it; stores nothing: every reading route of the visible graphs (definition, nodes, edges, ports, output values, layout, graph properties), `data/` read, environment value names and status, the catalog and plugins; sending to and receiving from endpoints; data links |
| `use` | also set the flow up (changes that are stored): graph properties, `data/` write, environment values; and the inspector (one per engine: few sessions, shared with the editor, and a session may end the engine-wide lag pause) |
| `full` | everything: editing, starting and stopping graphs, tokens, hiding graphs |

- Below `full`, the environment file is named, not located (`GET /env`
  answers `.env`, and an error that names the file names it the same way:
  its folder may name the OS user). Below `use`, `GET /env` reports nothing
  writable, with the access level as the reason.

- A token (`nnt_` + 32 random bytes) is sent as `Authorization: Bearer`. A
  browser WebSocket, which cannot set headers, offers the subprotocols
  `nonoha` and `nonoha.token.<token>`; the engine answers `nonoha`.
- A client without a token gets the anonymous level: the narrowest of
  `RuntimeConfig(anonymous_level=...)` (the ceiling, default `full`),
  `--anonymous-level` and the list's `anonymous_level`. Default `full`: as
  before 1.3.
- The token list (`--access-file PATH`, or `<per-user dir>/nonoha/apps/<app_id>/access.json`)
  holds hashes only. While the engine runs it owns the list (an OS lock on
  `access.json.lock`) and changes it through the API; while it is stopped,
  `main.py --access-file PATH access issue|list|revoke|anonymous` does.
- Every route has a level in one table (`node_flow/router.py`
  `ROUTE_LEVELS`; a route missing from it needs `full`, and a test checks the
  table against the routes). A refusal is `401` with `WWW-Authenticate`
  (reason `token`) or `403` with reason `level` or `hidden`.
- Revoking a token, lowering the anonymous level or hiding a graph closes the
  WebSockets that may no longer stay.
- Files a browser opens without a header (an image, a new tab) use a data
  link: `POST /node-flow/graphs/{g}/data-links` returns a signed address
  (HMAC, at most 24 h, until the token is revoked or the engine restarts).

### Hidden graphs and thin graphs

A graph with `"hidden": true` in its definition (`PUT /node-flow/graphs/{g}/hidden`,
full) exists only for full clients: the others get `403` (reason `hidden`) and
do not see it in lists. Names are not secret. A `GraphControl` in a visible
graph cannot reach a hidden one.

To give a customer ports but not the design, split it in two graphs:

1. The design (nodes and wiring) goes into a hidden graph with input and
   output ports.
2. A thin visible graph holds a `GraphProxy` of it and wires the proxy to its
   own ports. Both graphs are on the startup list, the hidden one first: the
   engine loads the graphs in the list's order, and a graph refers only to
   graphs already loaded.
3. Editor nodes (inputs, displays) connect to the visible graph's own ports,
   never to the proxy directly: a client below `full` sees the read-only view,
   which draws the ports and the editor nodes on them, not the engine nodes.

An editor served by an engine before 1.3 cannot open a protected engine (it
sends no token).

### Sealed builds

`RuntimeConfig(graph_key=..., full_tokens=(...), anonymous_level="use",
external_plugins=False)` is what a sealed build runs with: the
graph files are read only encrypted with `graph_key` (`main.py
encrypt-graphs VNF`, the key on stdin; a plain definition next to them stops
the start), the developer's tokens are baked in as hashes (the list may then
hold `use` tokens only), and no plugin is loaded from outside the app. The
key is in the program: reading its code reveals the design. That is the
strength aimed at.

## Node Implementation

### Minimal Node (data-in → data-out)

```python
import numpy as np
from nonoha_core.node import BaseNode, NodeDoc
from nonoha_core.port import StaticTypeInputPort, StaticTypeOutputPort
from nonoha_core.data_type import DataType, PortValueType, PropertyDataType

class MyNode(BaseNode):
    # 1. describe() — catalog documentation (not used at runtime)
    @classmethod
    def describe(cls, properties=None):
        return NodeDoc(
            description="Multiplies input by a configurable factor",
            category="Custom",
            inputs={"in": "Input values"},
            outputs={"out": "Result"},
        )

    # 2. PROPERTIES — runtime configuration
    PROPERTIES = {
        "factor": {"description": "Multiplication factor", "default_value": 2.0, "data_type": "f64"},
    }

    def __init__(self, name: str):
        super().__init__(name, "MyNode")

        # 3. Define port value types
        value_type = PortValueType(DataType.Float32)

        # 4. Create input port and subscribe to data
        self._input = StaticTypeInputPort("in", [value_type])
        self._input.subscribe(id(self), self._on_input)
        self.inputs[self._input.name] = self._input

        # 5. Create output port
        self._output = StaticTypeOutputPort("out", [value_type])
        self.outputs[self._output.name] = self._output

    def _on_input(self, values: list[np.ndarray]):
        # values[0] is a numpy array with batch dimension
        factor = self.properties["factor"]
        result = values[0] * factor
        self._output.dispatch([result])

    def set_properties(self, properties: dict[str, PropertyDataType]):
        if "factor" in properties:
            self.properties["factor"] = float(properties["factor"])
        if self.parent_graph is not None:
            self.parent_graph.notify_node_updated(self)
```

### Source Node (activate/finalize pattern)

For nodes that produce data on their own (timers, sensors, etc.):

```python
import asyncio
import numpy as np
from nonoha_core.node import BaseNode, NodeDoc
from nonoha_core.port import StaticTypeOutputPort
from nonoha_core.data_type import DataType, PortValueType, PropertyDataType

class CounterNode(BaseNode):
    @classmethod
    def describe(cls, properties=None):
        return NodeDoc(
            description="Emits an incrementing counter at regular intervals",
            category="Custom",
            outputs={"count": "Current counter value"},
        )

    PROPERTIES = {
        "interval": {"description": "Seconds between ticks", "default_value": 1.0, "data_type": "f64"},
    }

    def __init__(self, name: str):
        super().__init__(name, "Counter")
        value_type = PortValueType(DataType.Float32)
        self._output = StaticTypeOutputPort("count", [value_type])
        self.outputs[self._output.name] = self._output
        self._count = 0
        self._task: asyncio.Task | None = None

    def activate(self):
        # Called when node enters a running graph — safe to use asyncio
        loop = asyncio.get_running_loop()
        self._task = loop.create_task(self._tick_loop())

    async def _tick_loop(self):
        while True:
            await asyncio.sleep(self.properties["interval"])
            self._count += 1
            self._output.dispatch([np.array([float(self._count)], dtype=np.float32)])

    def finalize(self):
        # Called on removal — clean up. No super().finalize() needed
        if self._task:
            self._task.cancel()
            self._task = None
```

### A Node Whose End Takes Time (finalize / wait_finalized)

`finalize()` runs on the event loop and must not wait there: not for a
thread, a child process, a device or the network. It tells them to stop.
A node whose release takes time also writes `wait_finalized()`, which
returns when the release is done (the same pair as asyncio's `close()` and
`wait_closed()`):

```python
    def finalize(self):
        self._quit.set()                      # tell the worker to end

    async def wait_finalized(self):
        if self._thread is not None:          # wait off the event loop
            await asyncio.to_thread(self._thread.join)
```

The engine awaits `wait_finalized()` after `finalize()` whenever it stops a
graph or removes a node, and starts nothing before it has returned: the
device, file or port the node held is free for the next node that takes it.
The end must come by itself (a child that does not leave is killed by the
node after its own timeout): the engine gives a graph 60 seconds and then
fails the operation. A node with nothing to wait for writes no
`wait_finalized()`.

### set_properties with Port Replacement

When properties change port types, replace ports atomically:

```python
def set_properties(self, properties: dict[str, PropertyDataType]):
    # 1. Extract new values (start from current)
    new_type_name = properties.get("value_type", self.properties["value_type"])

    # 2. Check if ports need replacement
    if new_type_name != self.properties["value_type"]:
        new_pvt = PortValueType(name_to_data_type(new_type_name))

        # 3. Unsubscribe old port
        self._input.unsubscribe(id(self))
        if self.parent_graph:
            self.parent_graph.disconnect_all_from_node_input(self.name, self._input.name)

        # 4. Create and subscribe new port
        self._input = StaticTypeInputPort("in", [new_pvt])
        self._input.subscribe(id(self), self._on_input)
        self.inputs[self._input.name] = self._input

    # 5. Update properties dict
    self.properties["value_type"] = new_type_name

    # 6. ALWAYS notify graph
    if self.parent_graph:
        self.parent_graph.notify_node_updated(self)
```

## Data Types

| DataType | Short Name | numpy dtype | Example |
| --- | --- | --- | --- |
| Bool | bool | np.bool_ | `np.array([True])` |
| Int8 | i8 | np.int8 | `np.array([1], dtype=np.int8)` |
| Uint8 | u8 | np.uint8 | |
| Int16 | i16 | np.int16 | |
| Uint16 | u16 | np.uint16 | |
| Int32 | i32 | np.int32 | |
| Uint32 | u32 | np.uint32 | |
| Int64 | i64 | np.int64 | |
| Uint64 | u64 | np.uint64 | |
| Float32 | f32 | np.float32 | `np.array([3.14], dtype=np.float32)` |
| Float64 | f64 | np.float64 | |
| Complex64 | c64 | np.complex64 | |
| Complex128 | c128 | np.complex128 | |
| String | str | np.dtypes.StringDType | `np.array(["hello"])` |
| Any | any | (varies) | Accepts all types |

## Custom App Development

Custom apps are HTML/JS served from `flows/default.vnf/app/` at `http://host:port/app`.

### WebSocket Endpoint

```
ws://{host}:{port}/node-flow/graphs/{graph_name}/endpoint/ws
```

The app communicates with a graph's input/output ports via binary WebSocket protocol
(`wss://` when the page is served over https, as behind a relay).

### Using nonoha-client.iife.js

```html
<script src="nonoha-client.iife.js"></script>
<script>
  // The engine serves the app: its address is the page's own (also behind a relay, on port 443)
  const gateway = window.location.host;
  const endpoint = NonohaClient.makeGraphEndpoint(gateway, 'app');

  // Listen for output data from graph
  endpoint.addOutputCallback((data) => {
    console.log('Port:', data.portName, 'Values:', data.values);
  });

  // Send data to graph input port once the socket is open
  // (dispatchInput returns false and sends nothing before)
  endpoint.addOpenedCallback(() => {
    endpoint.dispatchInput({
      portName: 'my_input',
      values: [{
        dataType: NonohaClient.PortDataType.Float32,
        shape: [1],
        array: new Float32Array([42.0])
      }]
    });
  });

  // Open the connection again when it drops
  endpoint.addClosedCallback((wasClean, code, reason) => {
    setTimeout(() => { endpoint.close(); endpoint.connect(); }, 2000);
  });

  // Connect: prepareEngine first takes the token a launcher (nonoha Hub) hands
  // over in the page's address; the socket sends it when it opens
  NonohaClient.prepareEngine(gateway).finally(() => endpoint.connect());
</script>
```

### Graph Requirements for App

The graph (`app.vng`) must define input/output ports in `graph.json`:

```json
{
  "inputs": {
    "my_input": {
      "values": [{"type": "f32"}]
    }
  },
  "outputs": {
    "my_output": {
      "values": [{"type": "f32"}]
    }
  },
  "nodes": {},
  "edges": []
}
```

If the app needs data from another graph, use GraphProxy nodes. A GraphProxy
refers to its target by name within the same flow (the loaded `.vnf`) and is
the connection between the two graphs: closed while its graph is built, open
while its graph runs. When it opens, each of its ports passes the latest
value of its source once, the inputs first and then the outputs, each in the
target's order; from then on values pass at once.

A graph runs only while the graphs it refers to run, and those are not
exchanged under it:

- `flow.json` lists the graphs in the order they start: a graph after the
  graphs it refers to. A graph listed before a graph it refers to, or whose
  target is not on the list, does not load when the engine starts (the
  error names the graph it refers to).
- A graph's references are what its nodes refer to now (a proxy's
  `graph_name`). A name that reaches the proxy as a value (its `@graph_name`
  port) is a reference from the moment it arrives: the graph named must run
  by then.
- A graph whose target does not run is not started (422), and a graph that
  running graphs refer to is neither stopped nor given another definition
  (409: stop the graphs that refer to it first). A graph cannot refer to
  itself or in a circle.
- The target's nodes, edges and ports can be changed one by one while both
  run. The proxy's ports follow the target's; an edge at a port the target
  no longer has stays in the referring graph as an invalid edge and delivers
  again when a port of that name is back. What is done to the target never
  rewrites the graph that refers to it (its edges, its dispatch flags).

GraphProxy,
GraphLoaded and GraphPropertiesChanged are implemented in `nonoha-core`
(`nonoha_core/nodes/graph_nodes.py`) and registered by core's
`register_nodes()`; the WebSocket-based PortValuesSend node and GraphControl
are engine-side.

### Changing graphs while the engine runs

While the engine runs, it is the only writer of `flow.json` and of the graph
files (it saves what it holds, so an edited file is overwritten). Change
graphs through its API instead (`docs/api-reference.md`, "Graphs While the
Engine Runs"); edit the files directly only while the engine is stopped.

- Small steps (a node, an edge, a property): the node, edge and property
  routes, as the editor uses them. The graph runs in every state in between.
- A whole change at once: `GET /node-flow/graphs/{name}/definition`, change
  the definition, `PUT` it back with `base_revision`. It is validated before
  anything changes, and rolled back when it does not start. A 409 means
  someone else (the person at the editor) changed the graph meanwhile: read
  it again and redo your change on top of theirs. An edge that cannot be made
  does not refuse the definition (it is kept as an invalid edge, as at a
  load): read `invalid_edges` in the answer, and check with `validate_only`
  first when the edges you add must deliver.
- `POST …/start`, `POST …/stop`, and `PUT /node-flow/flow/startup` for the
  list of graphs loaded at start. `GET /node-flow/flow` shows every graph.
- These operations (and adding or removing a node) are done one at a time,
  in the order asked. Stopping answers when the graph has ended; meanwhile
  its state is `stopping` and the other graphs run. The engine's shutdown
  takes its turn as well: nothing goes on, or starts, after it.
- New node types need a restart: plugin code is loaded when the engine
  starts.

A node must not touch the outside in `__init__` or `set_properties` (open a
device, bind a port, start a connection): a definition is built to validate
it while the present graph still runs. Acquire in `activate()`; in
`finalize()` tell what was acquired to stop, and wait for its end in
`wait_finalized()` ("A Node Whose End Takes Time").

## Graph Editor Settings (Node Layout)

Each `.vng` graph can have an editor layout file at:
`{graph}.vng/editors/nonoha-editor/models/settings.json`

Without this file, all nodes appear at default positions when opened in the editor.

```json
{
  "nodes": {
    "NodeName_1": { "type": "BasicEngineNode", "x": 400, "y": 300 },
    "$input:portName": { "type": "BasicPortNode", "x": 100, "y": 200 },
    "$output:portName": { "type": "BasicPortNode", "x": 800, "y": 200 },
    "$graph": { "width": 1400, "height": 800 }
  },
  "editor_edges": {}
}
```

Node type mapping:
- Engine nodes → `"BasicEngineNode"`; optional `"preview": "<output>"` shows that output inside the node
- Graph input/output ports → `"BasicPortNode"` (prefix `$input:` or `$output:`)
- `$graph` → canvas dimensions (no `type` field)
- Display/input nodes outside the graph → `"$editor:<Type>_<suffix>": {"type", "x", "y", "width"?, "height"?, "label"?, "data": {...}}`
  (types, handle names and `data` settings: `editor_html/editor-nodes.json`; `nonoha ws catalog` writes it next to the catalog)
- Waypoints → `"$wp:<id>": {"type": "WaypointNode", "x", "y"}` (its center, relative to `$graph`)

Positions are on the editor's 20 px grid, as a drag in the editor leaves them:
`x` and `y` of a node (its top-left) are multiples of 20, and a waypoint's
`x` and `y` (its center) are 10 plus a multiple of 20. Engine nodes, ports
and waypoints are relative to the `$graph` frame, display and input nodes
are absolute. On the grid, nodes at the same `y` have their port rows in line
and ports of the same row join with a straight line (where the rows are:
`grid` in `editor_html/editor-nodes.json`).

`editor_edges` entries are `{"source", "sourceHandle", "target", "targetHandle", "waypoints"?}`,
keyed `<source>[:<handle>]-<target>[:<handle>]`:
- `$output:<port>` → display node: solid edge, every value
- engine node output → display node: dashed edge, sampled by the inspector
- display/input node → `$input:<port>`
- engine edges only need an entry to carry `waypoints`

Lay graphs out left to right, keep display nodes outside the `$graph` frame,
and route long edges through waypoints.

## Node Lifecycle

```
__init__()  →  [added to graph]  →  activate()  →  [running]  →  finalize()  →  wait_finalized()
  │                                      │                            │                │
  │ Define ports, properties             │ Get event loop,            │ Cancel tasks,  │ (async, optional)
  │ Subscribe callbacks                  │ start tasks,               │ tell threads   │ Return when what
  │ NO side effects                      │ open connections           │ to stop. Does  │ was told to stop
  │                                      │                            │ NOT wait       │ has ended
```

### One Base Class, and Interfaces Beside It

A node class takes its behavior from one base class (`BaseNode`). Beside
it, it may implement interfaces: classes that are an `ABC` with abstract
methods only (no state, no behavior), such as `GraphReferrer` (a node that
refers to other graphs: the flow asks it which). Do not take behavior from
two bases. What a node uses to do its work is a member, not a base class.
Interfaces are named for the role, without a prefix (`GraphReferrer`, as
`Iterable` or `Loader` in Python's standard library).

```python
class GraphProxyNode(BaseNode, GraphReferrer):   # is a BaseNode; implements GraphReferrer
    ...
```

## REST API Quick Reference

```
GET  /node-flow/graphs                              # List graphs
GET  /node-flow/catalog/nodes                       # Node catalog
GET  /node-flow/capabilities                        # Engine version and features (1.1+)
GET  /node-flow/plugins                             # Loaded plugins (+ static path, rev)
GET  /plugins/{plugin_id}/static/...                 # Plugin static files (views)
WS   /node-flow/graphs/{graph}/inspector/ws         # Inspector (sampling, activity)
GET    /node-flow/tokens/me                         # Who this client is: its level (and token id and name)
GET    /node-flow/tokens                            # Token list (full; never values)
POST   /node-flow/tokens  {"name": "...", "level": "use"}  # Issue (full); the value is in this answer only
DELETE /node-flow/tokens/{id}                       # Revoke (full)
PUT    /node-flow/access/anonymous-level            # What a client without a token may do (full)
PUT    /node-flow/graphs/{graph}/hidden  {"hidden": true}  # Hide a graph from all but full (full)
POST   /node-flow/graphs/{graph}/data-links         # A signed address for data files (use, with a token)
GET    /node-flow/env                               # Environment value names and status (never values)
PUT    /node-flow/env/{name}  {"value": "..."}       # Set a declared value (written to .env)
DELETE /node-flow/env/{name}                         # Remove it

POST   /node-flow/graphs/{graph}/nodes              # Create node
DELETE /node-flow/graphs/{graph}/nodes/{node}        # Delete node
PATCH  /node-flow/graphs/{graph}/nodes/{node}/properties  # Set properties
GET    /node-flow/graphs/{graph}/nodes/{node}        # Get node info

POST   /node-flow/graphs/{graph}/edges              # Connect nodes
DELETE /node-flow/graphs/{graph}/edges/{edge}        # Disconnect
```

## Source Code Map

| Path | Description |
| --- | --- |
| `packages/nonoha-core/src/nonoha_core/node.py` | BaseNode class |
| `packages/nonoha-core/src/nonoha_core/port.py` | Port classes (StaticTypeInputPort, StaticTypeOutputPort) |
| `packages/nonoha-core/src/nonoha_core/data_type.py` | DataType enum, PortValueType |
| `packages/nonoha-core/src/nonoha_core/node_registry.py` | NodeRegistry |
| `packages/nonoha-core/src/nonoha_core/nodes/` | Built-in node implementations |
| `packages/nonoha-core/src/nonoha_core/inspection/` | Inspector (probes, budgets, sample frames) |
| `nonoha_engine/node_flow/router.py` | REST/WebSocket API |
| `nonoha_engine/node_flow/inspector_ws.py` | Inspector WebSocket host |
| `nonoha_engine/node_flow/node.py` | WebSocket endpoint binary protocol |
| `templates/default/` | Template workspace (plugins, app, graphs) |

## Detailed Documentation

| Document | Content |
| --- | --- |
| `docs/plugin-system/development-guide.md` | Step-by-step plugin tutorial |
| `docs/plugin-system/api-reference.md` | Plugin API reference |
| `docs/api-reference.md` | Engine REST API |
| `packages/nonoha-core/docs/port-system-specification.md` | Port system, batch dimensions, dispatch |
| `packages/nonoha-core/docs/nodegraph-architecture.md` | Core architecture |
| `packages/nonoha-core/docs/adding-node-properties.md` | Property system patterns |
