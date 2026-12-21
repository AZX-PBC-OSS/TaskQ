"""The flows demo: a static DAG and a streaming chain on real TaskQ workers.

``app.py`` defines the static DAG (fan-out collect, typed route, bounded
review loop, HITL signal, child flow, durable timer, run reservation,
windowed deduplication, terminal hook, and durable decisions).
``streaming.py`` defines the separate streaming chain (caller-owned page
transactions, backpressure, cursor resume, and the barrier's conservation
report). Start with ``README.md`` for the run commands.
"""
