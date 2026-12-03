"""DataFileWrite and DataFileRead: texts as files of the graph's data folder.

For texts a graph produces now and then (a document, a note, a state to keep).
Each node works inside one folder of the data folder, named by its 'folder'
property: a path it is given cannot leave that folder. The file is read or
written on a worker thread, one request after the other; the outputs are
dispatched on the event loop.
"""

from __future__ import annotations

import asyncio
import logging
import os
import pathlib

import numpy as np

from nonoha_core.data_type import DataType, PortValueType, PropertyDataType
from nonoha_core.node import BaseNode, NodeDoc
from nonoha_core.port import PortValue, StaticTypeInputPort, StaticTypeOutputPort

logger = logging.getLogger(__name__)

STR = PortValueType(DataType.String)
MODES = ("replace", "append")


def _text(value: str) -> list:
    return [np.array([value])]


class _DataFileNode(BaseNode):
    """One folder of the data folder, and requests done one after the other off the loop."""

    def _init_file_node(self):
        self._path = ""
        self._loop: asyncio.AbstractEventLoop | None = None
        self._last: asyncio.Task | None = None
        self._out_error = StaticTypeOutputPort("error", [STR])

    def activate(self):
        self._loop = asyncio.get_running_loop()

    def finalize(self):
        self._loop = None  # requests under way finish; nothing is dispatched after this

    def _on_path(self, values: list[PortValue]):
        self._path = str(values[0][-1])

    def _target(self, writable: bool) -> tuple[pathlib.Path, str]:
        """The file the current path names, and that path from the data folder; raises ValueError."""
        graph = self.parent_graph
        storage = getattr(graph, "data_storage", None)
        if storage is None:
            raise ValueError("the graph has no data folder")
        folder = str(self.properties["folder"]).strip("/")
        if not self._path or self._path.startswith("/"):
            raise ValueError("no file path")
        relative = f"{folder}/{self._path}" if folder else self._path
        try:
            target = storage.validate_path(relative, writable=writable)
        except PermissionError:
            raise ValueError("the data folder is read-only") from None
        if folder and (storage.data_dir / folder).resolve() not in target.parents:
            raise ValueError(f"the path leaves '{folder}/'")
        if writable and storage.readonly:
            raise ValueError("the data folder is read-only")
        return target, relative

    def _queue(self, work, done):
        """Run ``work()`` on a worker thread after the requests before it, then ``done(result)`` on the loop."""
        if self._loop is None:
            self._out_error.dispatch(_text("not running"))
            return
        previous = self._last

        async def run():
            if previous is not None:
                await asyncio.wait([previous])
            try:
                result = await asyncio.to_thread(work)
            except OSError as e:
                result = e
            if self._loop is None:
                return
            if isinstance(result, OSError):
                self._out_error.dispatch(_text(f"{type(result).__name__}: {result.strerror or result}"))
            else:
                done(result)
            if self.parent_graph is not None:
                self.parent_graph.flush_outputs()  # a task's dispatch: nobody else commits it

        self._last = self._loop.create_task(run())

    def set_properties(self, properties: dict[str, PropertyDataType]):
        for key, desc in self.PROPERTIES.items():
            if key in properties:
                value = type(desc["default_value"])(properties[key])
                if key == "folder" and (".." in value.split("/") or value.startswith("/")):
                    raise ValueError("folder must be a folder inside the data folder")
                if key == "mode" and value not in MODES:
                    raise ValueError(f"mode must be one of {MODES}")
                self.properties[key] = value
        if self.parent_graph is not None:
            self.parent_graph.notify_node_updated(self)


class DataFileWriteNode(_DataFileNode):
    """Write a text to a file in the graph's data folder."""

    @classmethod
    def describe(cls, properties=None):
        return NodeDoc(
            description=(
                "Writes each text it receives, as it is (UTF-8, line endings unchanged), to the file "
                "'path' names, inside the folder 'folder' of the graph's data folder. 'replace' "
                "writes the file whole (a reader sees the old file or the new one), 'append' adds "
                "the text to its end. For texts written now and then; use Record for streams."
            ),
            category="Data",
            inputs={
                "path": "The file, a path inside 'folder' (kept until another one arrives)",
                "text": "The text; it is written when it arrives",
            },
            outputs={"written": "The file's path from the data folder, after each write", "error": "Why a text was not written"},
        )

    PROPERTIES = {
        "folder": {"description": "The folder of the data folder the node writes in; empty = the data folder itself", "data_type": "str", "default_value": "files"},
        "mode": {"description": "'replace' the file or 'append' to it", "data_type": "str", "default_value": "replace"},
    }

    def __init__(self, name: str):
        super().__init__(name, "DataFileWrite")
        self._init_file_node()
        for port_name, callback in (("path", self._on_path), ("text", self._on_text)):
            port = StaticTypeInputPort(port_name, [STR])
            port.subscribe(id(self), callback)
            self.inputs[port_name] = port
        self._out_written = StaticTypeOutputPort("written", [STR])
        self.outputs["written"] = self._out_written
        self.outputs["error"] = self._out_error

    def _on_text(self, values: list[PortValue]):
        text = str(values[0][-1])
        try:
            target, relative = self._target(writable=True)
        except ValueError as e:
            self._out_error.dispatch(_text(str(e)))
            return
        append = self.properties["mode"] == "append"

        def work():
            target.parent.mkdir(parents=True, exist_ok=True)
            # newline="": the text as it came, on every OS (Windows would write "\n" as "\r\n")
            if append:
                with open(target, "a", encoding="utf-8", newline="") as f:
                    f.write(text)
            else:
                partial = target.with_name(target.name + ".part")
                with open(partial, "w", encoding="utf-8", newline="") as f:
                    f.write(text)
                os.replace(partial, target)
            return relative

        self._queue(work, lambda written: self._out_written.dispatch(_text(written)))


class DataFileReadNode(_DataFileNode):
    """Read a text file of the graph's data folder."""

    @classmethod
    def describe(cls, properties=None):
        return NodeDoc(
            description=(
                "Reads the text file each 'path' names, inside the folder 'folder' of the graph's "
                "data folder, and outputs its content (UTF-8). A file larger than 'max_bytes' is "
                "not read."
            ),
            category="Data",
            inputs={"path": "The file, a path inside 'folder'; it is read when the path arrives"},
            outputs={"text": "The file's content", "error": "Why a file was not read"},
        )

    PROPERTIES = {
        "folder": {"description": "The folder of the data folder the node reads in; empty = the data folder itself", "data_type": "str", "default_value": "files"},
        "max_bytes": {"description": "The largest file that is read", "data_type": "i32", "default_value": 1_000_000},
    }

    def __init__(self, name: str):
        super().__init__(name, "DataFileRead")
        self._init_file_node()
        port = StaticTypeInputPort("path", [STR])
        port.subscribe(id(self), self._on_read)
        self.inputs["path"] = port
        self._out_text = StaticTypeOutputPort("text", [STR])
        self.outputs["text"] = self._out_text
        self.outputs["error"] = self._out_error

    def _on_read(self, values: list[PortValue]):
        self._on_path(values)
        try:
            target, _ = self._target(writable=False)
        except ValueError as e:
            self._out_error.dispatch(_text(str(e)))
            return
        limit = int(self.properties["max_bytes"])

        def work():
            if target.stat().st_size > limit:
                raise OSError(0, f"the file is larger than {limit} bytes")
            return target.read_bytes().decode("utf-8", errors="replace")

        self._queue(work, lambda text: self._out_text.dispatch(_text(text)))
