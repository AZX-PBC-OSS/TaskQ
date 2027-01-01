import pytest

from taskq.web._statement_timeout import set_statement_timeout


@pytest.mark.asyncio
async def test_set_statement_timeout_uses_the_shared_transaction_local_query() -> None:
    class _Connection:
        def __init__(self) -> None:
            self.calls: list[tuple[str, tuple[object, ...]]] = []

        async def execute(self, query: str, *args: object) -> str:
            self.calls.append((query, args))
            return "SET"

    connection = _Connection()

    await set_statement_timeout(connection, "50ms")

    assert connection.calls == [
        ("SELECT set_config('statement_timeout', $1, true)", ("50ms",))
    ]
