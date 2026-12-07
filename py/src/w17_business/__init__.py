"""w17 business SDK for Python (asyncio).

Serves a domain's business tier from what codegen wrote — ``descriptors.binpb``
and ``w17-business.json`` — with sdk/go's semantics: header forwarding,
distributed transactions, events after commit, ``w17.ErrorDetail`` errors
(``user_error``) whose sentences are translated into the caller's language
(``i18n``).

The project provides one function::

    def register_business(cfg, registry, clients):
        registry.register("notes.v1.NoteService", NoteService(cfg, registry, clients))

and the handler methods, named exactly as the RPCs, each taking the context
first: ``async def CreateNote(self, ctx, req)``. Pass ``ctx`` on to every call.
"""

import warnings as _warnings

from . import distx, egress, events, files, i18n, paging, principal, stores, sysevents
from .client import ServiceClient
from .config import Config, ConfigError
from .context import Context, CtxError, Metadata, background
from .distx import Outcome, on_commit
from .errors import (
    Code,
    ErrorInfo,
    UserError,
    error_detail,
    for_user,
    for_user_with,
    organization_required,
    user_error,
)
from .files import FileInfo, FileRefusedError, FileStore
from .i18n import t
from .stores import KvAlias, ObjectAlias, ObjectInfo, StoreRefusedError
from .runtime import App, Clients
from .secrets import Secret
from .server import Registry, RegistrationError, Served

__all__ = [
    "App",
    "Clients",
    "Code",
    "Config",
    "ConfigError",
    "Context",
    "CtxError",
    "ErrorInfo",
    "FileInfo",
    "FileRefusedError",
    "FileStore",
    "KvAlias",
    "Metadata",
    "ObjectAlias",
    "ObjectInfo",
    "Outcome",
    "Registry",
    "RegistrationError",
    "Secret",
    "Served",
    "ServiceClient",
    "StoreRefusedError",
    "UserError",
    "background",
    "distx",
    "egress",
    "error_detail",
    "events",
    "files",
    "for_user",
    "for_user_with",
    "i18n",
    "on_commit",
    "organization_required",
    "paging",
    "principal",
    "stores",
    "sysevents",
    "t",
    "user_error",
]


def __getattr__(name: str):
    # ``Status`` is ``Code``'s old name, kept until 0.4.
    if name == "Status":
        _warnings.warn("w17_business.Status is deprecated; use Code (removed in 0.4)",
                       DeprecationWarning, stacklevel=2)
        return Code
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
