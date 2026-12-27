# EventFlow

Durable asynchronous e-commerce event processing with explicit delivery, idempotency
and recovery semantics. **Implementation in progress.**

The local runtime uses Python and SQLite; GCP services are a separately documented
reference architecture. No cloud deployment has occurred. Events are original seeded
synthetic data, with versioned JSON contracts. See [architecture](docs/architecture.md)
and [GCP reference](docs/gcp-reference.md) for boundaries and decisions.

Software: MIT. Original synthetic data: CC0-1.0. Current validation and remaining work:
[PROGRESS.md](PROGRESS.md).
