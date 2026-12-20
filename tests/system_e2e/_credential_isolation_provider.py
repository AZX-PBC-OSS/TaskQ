"""File-backed PostgreSQL credential provider for the credential reload scenario.

The scenario owns two real PostgreSQL roles and rewrites a JSON credential
file atomically before sending SIGHUP. The provider reads the currently
published pair on each factory build, modelling a mounted secret whose
contents rotate. The file lives in the test's private temporary directory
and the provider never logs or includes its contents in an error.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

from taskq.auth import PgCredential

CREDENTIAL_FILE_ENV = "CREDENTIAL_ISOLATION_CREDENTIAL_FILE"
PROVIDER_REF = f"{__name__}:make_provider"


class FileBackedPgCredentialProvider:
    """A dynamic username and password pair read from a JSON file."""

    async def get_pg_credential(self) -> PgCredential:
        path = Path(os.environ[CREDENTIAL_FILE_ENV])
        document = json.loads(await asyncio.to_thread(path.read_text, encoding="utf-8"))
        username = document["username"]
        password = document["password"]
        if not isinstance(username, str) or not isinstance(password, str):
            raise ValueError("the credential file must hold string username and password fields")
        return PgCredential(username=username, password=password)


def make_provider() -> FileBackedPgCredentialProvider:
    """Zero-argument factory shape accepted by the worker credential setting."""
    return FileBackedPgCredentialProvider()
