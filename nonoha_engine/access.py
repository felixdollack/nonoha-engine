"""Who may do what with the engine's API: levels, tokens and the token list.

Levels, in order: ``none``, ``use``, ``full``.

- ``use``: run and set up what the flow offers. The visible graphs (read
  them, send their inputs, set their properties), data files, environment
  values. What that sets off depends on how the graphs are wired.
- ``full``: everything, also changing the design and the engine itself
  (definitions, nodes, edges, editor models, tokens, hiding graphs).

A hidden graph (``"hidden": true`` in its definition) is seen inside only by
``full`` clients; to others its routes answer 403. A graph whose definition
is unknown (not running) counts as hidden.

A client presents a token as ``Authorization: Bearer <token>``; a browser's
WebSocket, which cannot set headers, offers the subprotocols ``nonoha`` and
``nonoha.token.<token>``. A client without a token has the anonymous level
(default ``full``: the engine as it always was). The engine keeps SHA-256
hashes of tokens only.

The token list is a file: written by the running engine only (it holds an
OS lock on ``<list>.lock`` while it runs), and by the ``access`` subcommand
while no engine runs.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import datetime
import hashlib
import hmac
import json
import logging
import secrets
import sys
from dataclasses import asdict, dataclass, field
from enum import IntEnum
from pathlib import Path
from typing import Any, Callable, Iterator

from fastapi import APIRouter, Depends, HTTPException, WebSocketException
from fastapi.routing import APIRoute
from starlette.requests import HTTPConnection, Request
from starlette.responses import Response
from starlette.websockets import WebSocket

from . import env_file
from .files import replace_file

logger = logging.getLogger(__name__)

TOKEN_PREFIX = "nnt_"
SUBPROTOCOL = "nonoha"
_TOKEN_SUBPROTOCOL = "nonoha.token."
_LIST_VERSION = 1
_LINK_MAX_S = 24 * 3600


class Level(IntEnum):
    """What a client may do, each level all of the one below (docs: "Access").

    ``none``: nothing but asking who it is. ``interact``: read what the flow offers and exchange values with its
    graphs; it stores nothing. ``use``: also set the flow up (graph properties, data files, environment values:
    changes that are stored). ``full``: change the design, manage tokens, run the engine.
    """

    NONE = 0
    INTERACT = 1
    USE = 2
    FULL = 3

    @classmethod
    def parse(cls, text: str) -> "Level":
        try:
            return cls[text.strip().upper()]
        except KeyError:
            raise ValueError(f"Not a level: {text!r} (none, interact, use or full)") from None

    @property
    def label(self) -> str:
        return self.name.lower()


class AccessError(Exception):
    """An access operation that cannot be done; ``status`` is the HTTP status that says why."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def new_token() -> str:
    return TOKEN_PREFIX + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii").rstrip("=")


def token_hash(token: str) -> str:
    return "sha256:" + hashlib.sha256(token.encode("utf-8")).hexdigest()


def _today() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_list_path(explicit: str | None, app_id: str | None) -> Path | None:
    """The token list's file, decided like the ``.env``'s: explicit, else the app's per-user folder, else none."""
    if explicit:
        return Path(explicit).expanduser().resolve()
    if app_id:
        return env_file.resolve(None, app_id).with_name("access.json")
    return None


# -- the token list ----------------------------------------------------------------


@dataclass
class TokenRecord:
    id: str
    name: str
    hash: str
    level: Level
    created: str
    last_used: str | None = None

    def public(self) -> dict:
        return {"id": self.id, "name": self.name, "level": self.level.label, "created": self.created, "last_used": self.last_used}


@dataclass
class TokenList:
    """The content of the token list's file."""

    id: str = field(default_factory=lambda: secrets.token_hex(6))
    anonymous_level: Level = Level.FULL
    tokens: list[TokenRecord] = field(default_factory=list)

    @classmethod
    def read(cls, path: Path) -> "TokenList":
        """The list in ``path``; an empty list when the file does not exist. ValueError for a file that is not one."""
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return cls()
        except (OSError, ValueError) as e:
            raise ValueError(f"Cannot read the token list {path}: {e}") from None
        try:
            if data["version"] != _LIST_VERSION:
                raise ValueError(f"version {data['version']!r}")
            tokens = [
                TokenRecord(
                    id=str(t["id"]), name=str(t["name"]), hash=str(t["hash"]), level=Level.parse(t["level"]),
                    created=str(t["created"]), last_used=t.get("last_used"),
                )
                for t in data["tokens"]
            ]
            return cls(id=str(data["id"]), anonymous_level=Level.parse(data["anonymous_level"]), tokens=tokens)
        except (KeyError, TypeError, ValueError) as e:
            raise ValueError(f"Not a token list: {path} ({e})") from None

    def encode(self) -> bytes:
        data = {
            "version": _LIST_VERSION,
            "id": self.id,
            "anonymous_level": self.anonymous_level.label,
            "tokens": [{**asdict(t), "level": t.level.label} for t in self.tokens],
        }
        return (json.dumps(data, indent=2) + "\n").encode("utf-8")

    def issue(self, name: str, level: Level) -> tuple[TokenRecord, str]:
        if level is Level.NONE:
            raise ValueError("A token's level is interact, use or full")
        token = new_token()
        record = TokenRecord(id=secrets.token_hex(4), name=name, hash=token_hash(token), level=level, created=_now())
        self.tokens.append(record)
        return record, token

    def revoke(self, token_id: str) -> TokenRecord | None:
        for record in self.tokens:
            if record.id == token_id:
                self.tokens.remove(record)
                return record
        return None


class _ListLock:
    """An exclusive OS lock on ``<list>.lock``: one writer of the list at a time.

    POSIX: ``flock``. Windows: ``msvcrt.locking`` on the file's first byte
    (the file is given one byte, so the locked range exists).
    """

    def __init__(self, list_path: Path):
        self._path = list_path.with_name(list_path.name + ".lock")
        self._file = None

    def acquire(self) -> bool:
        self._path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        f = open(self._path, "a+b")
        try:
            if sys.platform == "win32":
                import msvcrt

                if f.seek(0, 2) == 0:
                    f.write(b"\0")
                    f.flush()
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            f.close()
            return False
        self._file = f
        return True

    def release(self):
        if self._file is None:
            return
        f, self._file = self._file, None
        try:
            if sys.platform == "win32":
                import msvcrt

                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
        f.close()  # closing also releases flock


@contextlib.contextmanager
def editing_list(path: Path) -> Iterator[TokenList]:
    """The list, to change while no engine runs with it; written when the block changed it and ended without an error."""
    lock = _ListLock(path)
    if not lock.acquire():
        raise AccessError(409, f"An engine runs with the token list {path}: change it through that engine's API")
    try:
        token_list = TokenList.read(path)
        before = token_list.encode()
        yield token_list
        if token_list.encode() != before:
            replace_file(path, token_list.encode(), private=True)
    finally:
        lock.release()


# -- the running engine's access -----------------------------------------------------


@dataclass(frozen=True)
class Client:
    """Who sent a request: its level, and the token it presented."""

    level: Level
    token: TokenRecord | None = None
    rejected: bool = False  # a token was presented that is not known


class Access:
    """The access of a running engine: who is who, the token list, data links and open connections."""

    def __init__(
        self,
        list_path: Path | None,
        *,
        anonymous_level: Level = Level.FULL,
        full_tokens: tuple[str, ...] = (),
        readonly: bool = False,
        fallback_id: str | None = None,
    ):
        """``anonymous_level``: the most a client without a token may do (the
        list can only narrow it). ``full_tokens``: hashes of full tokens the
        launcher fixes; then the list holds use tokens only. ``fallback_id``:
        what identifies this engine's tokens when it has no list (an app id)."""
        self._path = list_path
        self._ceiling = anonymous_level
        self._fixed = {
            h: TokenRecord(id=h.removeprefix("sha256:")[:8], name="built in", hash=h, level=Level.FULL, created="")
            for h in full_tokens
        }
        self._readonly = readonly
        self._fallback_id = fallback_id
        self._lock = _ListLock(list_path) if list_path is not None else None
        self._list = TokenList()
        self._by_hash: dict[str, TokenRecord] = dict(self._fixed)
        self._by_id: dict[str, TokenRecord] = {t.id: t for t in self._fixed.values()}
        self._write_lock = asyncio.Lock()
        self._link_key = secrets.token_bytes(32)  # per start: a restart ends every link
        self._connections: dict[int, tuple[Any, Client, str]] = {}

    # -- start and end --

    def open(self):
        """Take the list's lock and read it; AccessError when another engine has it, ValueError for a bad file."""
        if self._path is None:
            return
        if not self._lock.acquire():
            raise AccessError(409, f"Another engine runs with the token list {self._path}")
        try:
            token_list = TokenList.read(self._path)
            if self._fixed and any(t.level is Level.FULL for t in token_list.tokens):
                raise ValueError(f"The token list {self._path} holds full tokens, which this program does not take")
        except Exception:
            self._lock.release()
            raise
        self._list = token_list
        self._index()

    def close(self):
        if self._lock is not None:
            self._lock.release()

    def _index(self):
        self._by_hash = {**self._fixed, **{t.hash: t for t in self._list.tokens}}
        self._by_id = {t.id: t for t in self._by_hash.values()}

    # -- who is who --

    @property
    def anonymous_level(self) -> Level:
        return min(self._ceiling, self._list.anonymous_level)

    @property
    def id(self) -> str | None:
        """What identifies this engine's tokens to a client (the list's id, else the fallback)."""
        return self._list.id if self._path is not None else self._fallback_id

    def client(self, token: str | None) -> Client:
        anonymous = self.anonymous_level
        if anonymous is Level.FULL:
            return _FULL  # the engine as it always was: no token is looked at
        if token is None:
            return Client(anonymous)
        record = self._by_hash.get(token_hash(token))
        if record is None:
            return Client(anonymous, rejected=True)
        self._touch(record)
        return Client(record.level, record)

    def client_of(self, connection: HTTPConnection) -> Client:
        if self.anonymous_level is Level.FULL:
            return _FULL  # (no token is looked at, so none is looked for)
        return self.client(presented_token(connection.scope))

    def _touch(self, record: TokenRecord):
        """Note the day a token was used: the list is written at most once a day per token."""
        today = _today()
        if record.last_used == today or record.hash in self._fixed or self._readonly or self._path is None:
            return
        record.last_used = today
        try:
            asyncio.get_running_loop().create_task(self._save_quietly())
        except RuntimeError:
            pass  # no loop (a direct call): the next write keeps it

    # -- changes (full clients) --

    def _require_changes(self):
        if self._readonly:
            raise AccessError(409, "The engine is read-only: its tokens cannot be changed")
        if self._path is None:
            raise AccessError(409, "This engine has no token list (start it with --access-file)")

    async def issue(self, name: str, level: Level) -> tuple[TokenRecord, str]:
        self._require_changes()
        if level is Level.FULL and self._fixed:
            raise AccessError(403, "This program takes the full tokens it was built with only")
        async with self._write_lock:
            record, token = self._list.issue(name, level)
            try:
                await asyncio.to_thread(replace_file, self._path, self._list.encode(), private=True)
            except Exception:
                self._list.tokens.remove(record)
                raise
        self._index()
        return record, token

    async def revoke(self, token_id: str) -> bool:
        self._require_changes()
        async with self._write_lock:
            record = self._list.revoke(token_id)
            if record is None:
                return False
            try:
                await asyncio.to_thread(replace_file, self._path, self._list.encode(), private=True)
            except Exception:
                self._list.tokens.append(record)
                raise
        self._index()
        self.close_connections(lambda client, graph: client.token is record)
        return True

    async def set_anonymous_level(self, level: Level):
        self._require_changes()
        async with self._write_lock:
            earlier = self._list.anonymous_level
            self._list.anonymous_level = level
            try:
                await asyncio.to_thread(replace_file, self._path, self._list.encode(), private=True)
            except Exception:
                self._list.anonymous_level = earlier
                raise
        now = self.anonymous_level
        self.close_connections(lambda client, graph: client.token is None and client.level > now)

    def tokens(self) -> list[dict]:
        return [t.public() for t in self._list.tokens]

    async def _save_quietly(self):
        async with self._write_lock:
            try:
                await asyncio.to_thread(replace_file, self._path, self._list.encode(), private=True)
            except OSError as e:
                logger.warning(f"The token list could not be written: {e}")

    # -- open connections --

    @contextlib.contextmanager
    def connection(self, websocket: Any, client: Client, graph_name: str) -> Iterator[None]:
        key = id(websocket)
        self._connections[key] = (websocket, client, graph_name)
        try:
            yield
        finally:
            self._connections.pop(key, None)

    def close_connections(self, which: Callable[[Client, str], bool]):
        """Close the open WebSockets whose client may no longer reach them."""
        for websocket, client, graph_name in list(self._connections.values()):
            if which(client, graph_name):
                asyncio.get_running_loop().create_task(_close(websocket))

    # -- data links --

    def data_link(self, client: Client, graph_name: str, path: str, seconds: float) -> str:
        """A link that opens ``path`` (a file, or a folder and what is below it) until it expires."""
        if client.token is None:
            raise AccessError(403, "Only a client with a token makes data links (without one, open the data route itself)")
        expires = _epoch() + int(min(max(seconds, 1), _LINK_MAX_S))
        claim = json.dumps([client.token.id, graph_name, path, expires], separators=(",", ":")).encode("utf-8")
        signature = hmac.new(self._link_key, claim, "sha256").digest()
        return _b64(claim) + "." + _b64(signature)

    def open_data_link(self, link: str) -> tuple[Client, str, str]:
        """(client, graph, base path) of a link; AccessError when it is not valid now."""
        try:
            claim_text, signature_text = link.split(".", 1)
            claim = _unb64(claim_text)
            if not hmac.compare_digest(hmac.new(self._link_key, claim, "sha256").digest(), _unb64(signature_text)):
                raise ValueError("signature")
            token_id, graph_name, base, expires = json.loads(claim)
        except (ValueError, TypeError):
            raise AccessError(403, "Not a data link of this engine (or of an earlier start)") from None
        if _epoch() > expires:
            raise AccessError(403, "The data link has expired")
        record = self._by_id.get(token_id)
        if record is None:
            raise AccessError(403, "The token of this data link was revoked")
        return Client(record.level, record), graph_name, base


_FULL = Client(Level.FULL)


def _epoch() -> int:
    return int(datetime.datetime.now(datetime.timezone.utc).timestamp())


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


async def _close(websocket: Any):
    try:
        await websocket.close(code=1008)
    except Exception:
        pass  # it was closing already


# -- what a request presents ---------------------------------------------------------


def offered_subprotocols(scope: dict) -> list[str]:
    """The subprotocols a WebSocket handshake offers, split by hand (some servers hand the raw header)."""
    offered: list[str] = []
    for key, value in scope.get("headers", ()):
        if key == b"sec-websocket-protocol":
            offered += [p.strip() for p in value.decode("latin-1").split(",") if p.strip()]
    return offered


def presented_token(scope: dict) -> str | None:
    """The token a request presents: the Authorization header, else a WebSocket's token subprotocol."""
    for key, value in scope.get("headers", ()):
        if key == b"authorization":
            scheme, _, token = value.decode("latin-1").partition(" ")
            return token.strip() if scheme.lower() == "bearer" and token.strip() else None
    if scope.get("type") == "websocket":
        for protocol in offered_subprotocols(scope):
            if protocol.startswith(_TOKEN_SUBPROTOCOL):
                return protocol[len(_TOKEN_SUBPROTOCOL):]
    return None


async def accept_websocket(websocket: WebSocket):
    """Accept a WebSocket, with the ``nonoha`` subprotocol when it offered it.

    A browser drops a connection whose offered subprotocols the server does
    not answer. Every WebSocket of the API is accepted here.
    """
    offered = SUBPROTOCOL in offered_subprotocols(websocket.scope)
    await websocket.accept(subprotocol=SUBPROTOCOL if offered else None)


# -- the check of every route ----------------------------------------------------------


def route_check(access: Access, is_visible: Callable[[str], bool], levels: dict[tuple[str, str], Level]):
    """The check of every route of the API: the level the route needs, and hidden graphs.

    ``levels``: (method, route path) -> level; "WS" for WebSocket routes. A
    route that is not in it needs ``full``. Runs after routing, so the
    route is not matched twice (``checked_router`` puts it on every route).
    """

    def check(connection: HTTPConnection):
        client = access.client_of(connection)
        connection.state.client = client
        if client.level is Level.FULL:
            return
        route = connection.scope.get("route")
        method = "WS" if connection.scope["type"] == "websocket" else connection.scope["method"]
        if method == "HEAD":
            method = "GET"
        needed = levels.get((method, getattr(route, "path", "")), Level.FULL)
        if client.level < needed:
            if client.rejected:
                _refuse(connection, 401, "token", "The token is not known (revoked?)", 'Bearer error="invalid_token"')
            if client.token is None:
                _refuse(connection, 401, "token", "This route needs a token", "Bearer")
            _refuse(connection, 403, "level", f"This route needs the level {needed.label}")
        graph_name = connection.path_params.get("graph_name")
        if graph_name is not None and not is_visible(graph_name):
            _refuse(connection, 403, "hidden", "This graph is hidden")

    return check


def checked_router(check: Callable[[HTTPConnection], None], **router_args) -> APIRouter:
    """An APIRouter whose every route runs ``check`` first: an HTTP route
    before its handler, a WebSocket route once, as it connects (a dependency
    of the route, which an app that includes the router keeps).

    Not a dependency of every route: FastAPI would solve it on every request.
    """

    class CheckedRoute(APIRoute):
        def get_route_handler(self):
            handler = super().get_route_handler()

            async def checked(request: Request) -> Response:
                check(request)
                return await handler(request)

            return checked

    async def check_connection(websocket: WebSocket):
        check(websocket)

    class CheckedRouter(APIRouter):
        def add_api_websocket_route(self, path, endpoint, name=None, *, dependencies=None):
            super().add_api_websocket_route(
                path, endpoint, name, dependencies=[Depends(check_connection), *(dependencies or ())]
            )

    return CheckedRouter(route_class=CheckedRoute, **router_args)


def _refuse(connection: HTTPConnection, status: int, reason: str, message: str, authenticate: str | None = None):
    """Refuse the request: HTTP status with {"reason", "message"} (reason: token, level, hidden), or close the WebSocket."""
    if connection.scope["type"] == "websocket":
        raise WebSocketException(code=1008, reason=reason)
    headers = {"WWW-Authenticate": authenticate} if authenticate else None
    raise HTTPException(status_code=status, detail={"reason": reason, "message": message}, headers=headers)
