"""The files of one graph folder (``<name>.vng``): its definition and its editors' models.

A flow keeps them either plain (``graph.json``, ``editors/<editor>/models/<model>.json``)
or encrypted with the flow's key (``.vjb``: Fernet, AES-CBC with an HMAC and a
new IV per write). An encrypted flow reads encrypted files only: a plain
definition in it is an error, since a graph is code the engine runs and one
put there could read the others. A plain flow cannot read an encrypted one.
"""

from __future__ import annotations

import json
import pathlib
import re
from typing import Any

from cryptography.fernet import Fernet, InvalidToken

from ..files import replace_file

# Names of graphs, editors and editor models: they become folder and file names
NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,63}")

ENCRYPTED_SUFFIX = ".vjb"
PLAIN_SUFFIX = ".json"


class GraphCipher:
    """Encrypts and decrypts graph files with one key."""

    def __init__(self, key: str | bytes):
        self._fernet = Fernet(key)  # ValueError for a malformed key

    @staticmethod
    def new_key() -> str:
        return Fernet.generate_key().decode("ascii")

    def encrypt(self, text: str) -> bytes:
        return self._fernet.encrypt(text.encode("utf-8"))

    def decrypt(self, data: bytes) -> str:
        try:
            return self._fernet.decrypt(data).decode("utf-8")
        except InvalidToken:
            raise ValueError("not encrypted with this flow's key") from None


class GraphFiles:
    """Where a graph's files are and how they are read and written (plain or encrypted)."""

    def __init__(self, dir_path: pathlib.Path, cipher: GraphCipher | None):
        self.dir_path = dir_path
        self._cipher = cipher
        self._suffix = ENCRYPTED_SUFFIX if cipher is not None else PLAIN_SUFFIX
        self._other_suffix = PLAIN_SUFFIX if cipher is not None else ENCRYPTED_SUFFIX

    @property
    def encrypted(self) -> bool:
        return self._cipher is not None

    @property
    def definition_path(self) -> pathlib.Path:
        return self.dir_path / f"graph{self._suffix}"

    @property
    def data_dir_path(self) -> pathlib.Path:
        return self.dir_path / "data"

    def has_definition(self) -> bool:
        return self.definition_path.exists()

    def read_definition(self) -> str:
        """The definition's text; ValueError saying what is wrong."""
        other = self.dir_path / f"graph{self._other_suffix}"
        if self._cipher is not None and other.exists():
            raise ValueError(f"A plain definition in an encrypted flow: {other}")
        if not self.definition_path.exists():
            if other.exists():
                raise ValueError(f"An encrypted definition needs the flow's key: {other}")
            raise ValueError(f"Graph file not found in: {self.dir_path}")
        return self._read(self.definition_path)

    def write_definition(self, text: str) -> None:
        replace_file(self.definition_path, self._encode(text))

    def editor_model_path(self, editor_name: str, model_name: str) -> pathlib.Path:
        """The model's file; ValueError for a name that is not a plain file name."""
        if not NAME.fullmatch(editor_name) or not NAME.fullmatch(model_name):
            raise ValueError(f"Not an editor model name: {editor_name}/{model_name}")
        return self.dir_path / "editors" / editor_name / "models" / f"{model_name}{self._suffix}"

    def read_editor_model(self, editor_name: str, model_name: str) -> dict[str, Any]:
        """The model; {} when it has no file yet. ValueError for a bad name or content."""
        path = self.editor_model_path(editor_name, model_name)
        if not path.exists():
            return {}
        model = json.loads(self._read(path))
        if not isinstance(model, dict):
            raise ValueError(f"Not an editor model: {path}")
        return model

    def write_editor_model(self, editor_name: str, model_name: str, model: dict[str, Any]) -> None:
        replace_file(self.editor_model_path(editor_name, model_name), self._encode(json.dumps(model, indent=2)))

    def _read(self, path: pathlib.Path) -> str:
        data = path.read_bytes()
        return self._cipher.decrypt(data) if self._cipher is not None else data.decode("utf-8")

    def _encode(self, text: str) -> bytes:
        return self._cipher.encrypt(text) if self._cipher is not None else text.encode("utf-8")


def encrypt_flow(vnf_path: pathlib.Path, cipher: GraphCipher) -> list[pathlib.Path]:
    """Encrypt every graph file of a flow folder in place; the plain files are removed.

    Files already encrypted are left as they are. Returns the files written.
    """
    written: list[pathlib.Path] = []
    for graph_dir in sorted((vnf_path / "graphs").glob("*.vng")):
        if not graph_dir.is_dir():
            continue
        plain = GraphFiles(graph_dir, None)
        encrypted = GraphFiles(graph_dir, cipher)
        if plain.has_definition():
            encrypted.write_definition(plain.read_definition())
            plain.definition_path.unlink()
            written.append(encrypted.definition_path)
        for model_path in sorted((graph_dir / "editors").glob(f"*/models/*{PLAIN_SUFFIX}")):
            editor_name, model_name = model_path.parent.parent.name, model_path.stem
            encrypted.write_editor_model(editor_name, model_name, plain.read_editor_model(editor_name, model_name))
            model_path.unlink()
            written.append(encrypted.editor_model_path(editor_name, model_name))
    return written
