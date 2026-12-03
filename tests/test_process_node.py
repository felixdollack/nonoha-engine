"""Tests for ProcessNode focusing on the status port contract.

Specifically: status must dispatch the supervisor's current state on
activate(), so downstream consumers see a known initial value instead
of waiting for the first real state transition.
"""

import asyncio

import numpy as np

from nonoha_engine.node_flow.nodes.process_nodes import ProcessNode, ProcessState


def test_process_node_port_structure():
    node = ProcessNode("test")
    assert "start" in node.inputs
    assert "stop" in node.inputs
    assert "status" in node.outputs
    assert "stdout" in node.outputs
    assert "stderr" in node.outputs
    assert "exit_code" in node.outputs


def test_process_node_status_dispatched_on_activate():
    """activate() must dispatch the initial STOPPED (=0) state to the
    status port so downstream consumers (e.g. Equal-based auto-restart
    chains) can react to the cold-boot state instead of staying
    uninformed until the first real state transition.
    """
    status_results: list[np.ndarray] = []

    async def run():
        node = ProcessNode("test")
        node.outputs["status"].subscribe(
            0, lambda v: status_results.append(v[0])
        )
        node.activate()
        node.finalize()

    asyncio.run(run())

    # Exactly one dispatch from activate(), with value = STOPPED (0).
    assert len(status_results) == 1
    arr = status_results[0]
    assert arr.shape == (1,)
    assert arr.dtype == np.uint8
    assert int(arr[0]) == ProcessState.STOPPED.value
    assert int(arr[0]) == 0


def test_output_that_is_not_utf8_does_not_stop_the_reader(tmp_path):
    """A byte that is not UTF-8 becomes U+FFFD; the lines after it still
    arrive and the child runs to its end (its pipe is still read)."""
    import sys
    import time

    script = tmp_path / "child.py"
    script.write_text(
        "import sys\n"
        "sys.stdout.buffer.write(b'\\xff\\xfe broken\\n'); sys.stdout.flush()\n"
        "print('after', flush=True)\n"
        "for i in range(2000): print('x' * 60, flush=False)\n"  # more than a pipe buffer
        "print('end', flush=True)\n",
        encoding="utf-8",
    )
    lines: list[str] = []
    codes: list[int] = []

    async def run():
        node = ProcessNode("p")
        node.set_properties({"command": sys.executable, "arguments": str(script)})
        node.outputs["stdout"].subscribe(1, lambda v: lines.append(str(v[0][0])))
        node.outputs["exit_code"].subscribe(1, lambda v: codes.append(int(v[0][0])))
        node.activate()
        node.inputs["start"].dispatch([np.array([True])])
        deadline = time.monotonic() + 15
        while not codes and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        node.finalize()

    asyncio.run(run())
    assert codes == [0]
    assert "�" in lines[0] and "after" in lines and lines[-1] == "end"


# A child that holds a port: bound means the port was free when it started
_HOLDS_A_PORT = (
    "import socket, sys, time\n"
    "held = socket.socket()\n"
    "try:\n"
    "    held.bind(('127.0.0.1', int(sys.argv[1])))\n"
    "except OSError:\n"
    "    print('busy', flush=True)\n"
    "    sys.exit(3)\n"
    "held.listen()\n"
    "print('bound', flush=True)\n"
    "time.sleep(600)\n"
)


def _free_port() -> int:
    import socket

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_finalize_tells_the_process_to_stop_and_the_wait_returns_when_it_has_left(tmp_path):
    """finalize() does not wait for the child (the event loop goes on);
    wait_finalized() returns when it has left: what it held is free."""
    import socket
    import sys
    import time

    script = tmp_path / "child.py"
    script.write_text(_HOLDS_A_PORT, encoding="utf-8")
    port = _free_port()
    lines: list[str] = []

    async def run():
        node = ProcessNode("p")
        node.set_properties({"command": sys.executable, "arguments": f"{script} {port}"})
        node.outputs["stdout"].subscribe(1, lambda v: lines.append(str(v[0][0])))
        node._do_activate()
        node.inputs["start"].dispatch([np.array([True])])
        deadline = time.monotonic() + 15
        while not lines and time.monotonic() < deadline:
            await asyncio.sleep(0.05)

        joined: list[int] = []
        worker = node._supervisor._worker_thread
        join = worker.join
        worker.join = lambda *args: (joined.append(1), join(*args))[1]
        node._do_finalize()
        in_finalize = list(joined)
        await node.wait_finalized()
        return in_finalize, joined

    in_finalize, joined = asyncio.run(run())
    assert lines == ["bound"]
    assert in_finalize == [] and joined == [1]
    with socket.socket() as again:
        again.bind(("127.0.0.1", port))  # the child has left: the port is free
