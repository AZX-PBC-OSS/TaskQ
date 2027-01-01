# JSON serialization

Use `taskq.serialization` when application code or tests need the same JSON
encoding and decoding contract TaskQ uses at its persistence boundary.

- `dumps(value)` returns UTF-8 JSON bytes.
- `dumps_str(value)` returns equivalent JSON text.
- `dumps_jsonb_str(value)` returns JSONB-safe text and rejects NUL characters
  before PostgreSQL does.
- `loads(data)` decodes bytes or text to plain JSON values. It does not restore
  UUID or datetime instances; validate decoded values with the payload or
  result model that owns their types.

::: taskq.serialization
