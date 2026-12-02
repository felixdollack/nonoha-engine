"""The address people open this engine at, given to nodes as ``NONOHA_ENGINE_URL``.

A node that sends a link to its own pages (a notice, a message, an app's
help) builds it from this value. It is the start option ``--external-url``
when the launcher gives one (a remote access bridge, a reverse proxy, a LAN
name), otherwise this machine's own address. The value is the engine's, not
the deployment's: it overrides the OS environment and the ``.env`` file, and
clients cannot write it (the ``NONOHA_`` prefix is reserved).
"""

from __future__ import annotations

import os
from urllib.parse import urlsplit

ENGINE_URL_NAME = "NONOHA_ENGINE_URL"

# Bind addresses that mean "every interface": people on this machine open loopback
_EVERY_INTERFACE = ("0.0.0.0", "::", "")


def parse_external_url(value: str) -> str:
    """``--external-url``: an http(s) origin (scheme, host, optional port; no
    path, query or user). Returned with a lower-case host and no trailing slash.
    Raises ValueError with what is wrong."""
    parts = urlsplit(value.strip())
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(f"--external-url must be an http:// or https:// address with a host name: {value!r}")
    if parts.username is not None or parts.password is not None:
        raise ValueError(f"--external-url must not carry a user name or password: {value!r}")
    if parts.path not in ("", "/") or parts.query or parts.fragment:
        raise ValueError(f"--external-url is an origin only (no path, query or fragment): {value!r}")
    try:
        port = parts.port
    except ValueError:
        raise ValueError(f"--external-url has an invalid port: {value!r}") from None
    host = parts.hostname
    if ":" in host:
        host = f"[{host}]"
    return f"{parts.scheme}://{host}" + (f":{port}" if port is not None else "")


def engine_url(external_url: str | None, host: str, port: int) -> str:
    """The external URL when given, else this machine's address of the engine."""
    if external_url:
        return external_url
    local = "127.0.0.1" if host in _EVERY_INTERFACE else host
    if ":" in local:
        local = f"[{local}]"
    return f"http://{local}:{port}"


def set_in_process(url: str) -> None:
    """At start, before plugins load and threads run: the engine's value wins
    over the OS environment and the ``.env`` file."""
    os.environ[ENGINE_URL_NAME] = url
