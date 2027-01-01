"""Public JSON serialization helpers for TaskQ payloads and results.

``dumps`` returns UTF-8 JSON bytes. ``dumps_str`` returns text for consumers
that require it, such as asyncpg's JSONB codec. ``dumps_jsonb_str`` additionally
rejects NUL characters that PostgreSQL cannot store in ``jsonb``. ``loads``
decodes a JSON document but does not restore UUIDs or datetimes to Python
objects; validate the decoded value with the consuming model when typed values
are required.
"""

from taskq._json import dumps, dumps_jsonb_str, dumps_str, loads

__all__ = ["dumps", "dumps_jsonb_str", "dumps_str", "loads"]
