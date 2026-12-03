"""Graph files: plain or encrypted with the flow's key, and names that stay in the graph's folder."""

import asyncio
import json
import pathlib

import pytest

from nonoha_core.node_registry import NodeRegistry

from nonoha_engine.node_flow.data_storage import DataStorage
from nonoha_engine.node_flow.graph_files import GraphCipher, GraphFiles, encrypt_flow
from nonoha_engine.node_flow.node_flow import NodeFlow

DEFINITION = {"properties": {}, "nodes": {}, "inputs": {}, "outputs": {}, "edges": []}


def make_flow(root: pathlib.Path, graphs=("main",)) -> pathlib.Path:
    vnf = root / "default.vnf"
    for name in graphs:
        graph_dir = vnf / "graphs" / f"{name}.vng"
        (graph_dir / "editors" / "nonoha-editor" / "models").mkdir(parents=True)
        (graph_dir / "graph.json").write_text(json.dumps(DEFINITION), encoding="utf-8")
        (graph_dir / "editors" / "nonoha-editor" / "models" / "settings.json").write_text(
            json.dumps({"nodes": {"Secret": {"x": 1}}}), encoding="utf-8"
        )
    (vnf / "flow.json").write_text(json.dumps({"graphs": list(graphs)}), encoding="utf-8")
    return vnf


def test_encrypt_flow_replaces_every_plain_file(tmp_path):
    vnf = make_flow(tmp_path, ("a", "b"))
    cipher = GraphCipher(GraphCipher.new_key())
    written = encrypt_flow(vnf, cipher)
    assert len(written) == 4
    plain = [p for p in vnf.rglob("*.json") if p.name != "flow.json"]
    assert plain == []  # no plain graph file is left
    files = GraphFiles(vnf / "graphs" / "a.vng", cipher)
    assert json.loads(files.read_definition()) == DEFINITION
    assert files.read_editor_model("nonoha-editor", "settings") == {"nodes": {"Secret": {"x": 1}}}
    assert b"Secret" not in (vnf / "graphs" / "a.vng" / "editors" / "nonoha-editor" / "models" / "settings.vjb").read_bytes()


def test_an_encrypted_flow_reads_encrypted_graphs_only(tmp_path):
    vnf = make_flow(tmp_path)
    cipher = GraphCipher(GraphCipher.new_key())
    encrypt_flow(vnf, cipher)
    graph_dir = vnf / "graphs" / "main.vng"

    # Without the key the flow cannot read it
    with pytest.raises(ValueError, match="needs the flow's key"):
        GraphFiles(graph_dir, None).read_definition()
    # Another key cannot either
    with pytest.raises(ValueError, match="not encrypted with this flow's key"):
        GraphFiles(graph_dir, GraphCipher(GraphCipher.new_key())).read_definition()
    # A plain definition put next to it stops the read (a graph is code the engine runs)
    (graph_dir / "graph.json").write_text(json.dumps(DEFINITION), encoding="utf-8")
    with pytest.raises(ValueError, match="plain definition in an encrypted flow"):
        GraphFiles(graph_dir, cipher).read_definition()


def test_an_encrypted_flow_does_not_start_with_a_plain_graph(tmp_path):
    vnf = make_flow(tmp_path, ("main",))
    cipher = GraphCipher(GraphCipher.new_key())
    encrypt_flow(vnf, cipher)
    added = vnf / "graphs" / "added.vng"
    added.mkdir()
    (added / "graph.json").write_text(json.dumps(DEFINITION), encoding="utf-8")
    (vnf / "flow.json").write_text(json.dumps({"graphs": ["main", "added"]}), encoding="utf-8")

    async def load():
        flow = NodeFlow(NodeRegistry(), cipher)
        try:
            await flow.load_node_flow_from_path(vnf)
        finally:
            flow.finalize()

    with pytest.raises(RuntimeError, match="added"):
        asyncio.run(load())


def test_an_encrypted_graph_writes_encrypted_files(tmp_path):
    vnf = make_flow(tmp_path)
    cipher = GraphCipher(GraphCipher.new_key())
    encrypt_flow(vnf, cipher)

    async def run():
        flow = NodeFlow(NodeRegistry(), cipher)
        try:
            await flow.load_node_flow_from_path(vnf)
            graph = flow.get_graph("main")
            await graph.put_editor_model_value("nonoha-editor", "settings", "nodes.Other", {"x": 2})
            await graph.persist.save()
        finally:
            flow.finalize()

    asyncio.run(run())
    graph_dir = vnf / "graphs" / "main.vng"
    assert not (graph_dir / "graph.json").exists()
    model = GraphFiles(graph_dir, cipher).read_editor_model("nonoha-editor", "settings")
    assert model["nodes"]["Other"] == {"x": 2}
    assert not (graph_dir / "editors" / "nonoha-editor" / "models" / "settings.json").exists()


@pytest.mark.parametrize("editor, model", [
    ("..", "settings"),
    ("nonoha-editor", ".."),
    ("..\\..", "graph"),
    ("nonoha-editor/../..", "graph"),
    ("nonoha-editor", "settings.json"),
    ("", "settings"),
])
def test_editor_model_names_stay_in_the_graph_folder(tmp_path, editor, model):
    files = GraphFiles(tmp_path, None)
    with pytest.raises(ValueError, match="Not an editor model name"):
        files.editor_model_path(editor, model)

    async def run():
        flow = NodeFlow(NodeRegistry())
        vnf = make_flow(tmp_path / "flow")
        try:
            await flow.load_node_flow_from_path(vnf)
            graph = flow.get_graph("main")
            with pytest.raises(ValueError, match="Not an editor model name"):
                await graph.get_editor_model_value(editor, model, "nodes")
            with pytest.raises(ValueError, match="Not an editor model name"):
                await graph.put_editor_model_value(editor, model, "nodes", {})
        finally:
            flow.finalize()

    asyncio.run(run())


@pytest.mark.parametrize("path", ["../x", "a/../../x", "a\\..\\..\\x", "/etc/passwd", "//etc/passwd", ".trash/x"])
def test_data_paths_stay_in_the_data_folder(tmp_path, path):
    data = tmp_path / "data"
    data.mkdir()
    with pytest.raises(ValueError):
        DataStorage(data).validate_path(path)


def test_a_sibling_folder_with_the_same_prefix_is_outside(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    (tmp_path / "data2").mkdir()
    (tmp_path / "data2" / "secret.txt").write_text("x", encoding="utf-8")
    with pytest.raises(ValueError):
        DataStorage(data).validate_path("../data2/secret.txt")
    assert DataStorage(data).validate_path("") == data.resolve()
    assert DataStorage(data).validate_path("reports/a.md") == data.resolve() / "reports" / "a.md"


def test_a_link_that_leads_out_is_outside(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    (tmp_path / "elsewhere").mkdir()
    try:
        (data / "link").symlink_to(tmp_path / "elsewhere", target_is_directory=True)
    except OSError:
        pytest.skip("this system does not let the test make a symbolic link")
    with pytest.raises(ValueError):
        DataStorage(data).validate_path("link/secret.txt")


def test_a_link_to_a_sibling_with_the_same_prefix_is_outside(tmp_path):
    """The resolved path starts with the folder's text, but not by a whole part."""
    data = tmp_path / "data"
    data.mkdir()
    (tmp_path / "data2").mkdir()
    try:
        (data / "link").symlink_to(tmp_path / "data2", target_is_directory=True)
    except OSError:
        pytest.skip("this system does not let the test make a symbolic link")
    with pytest.raises(ValueError):
        DataStorage(data).validate_path("link/secret.txt")
    assert DataStorage(data).validate_path("data2.txt") == data.resolve() / "data2.txt"
