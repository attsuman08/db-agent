![Calagopus Logo](https://calagopus.com/fulllogo.svg)

# DB Agent

[![Rust](https://img.shields.io/badge/rust-stable-orange.svg?logo=rust)](https://www.rust-lang.org/)
[![License](https://img.shields.io/github/license/calagopus/db-agent?color=blue)](https://github.com/calagopus/db-agent/blob/main/LICENSE)
[![GitHub issues](https://img.shields.io/github/issues/calagopus/db-agent)](https://github.com/calagopus/db-agent/issues)
[![GitHub stars](https://img.shields.io/github/stars/calagopus/db-agent)](https://github.com/calagopus/db-agent/stargazers)
[![Discord](https://img.shields.io/discord/1429911351777824892?label=discord&logo=discord&color=5865F2)](https://discord.gg/uSM8tvTxBV)

db-agent is a high-performance, low-latency database proxy and agent written in Rust. It is designed to handle database-routing and provisioning
for PostgreSQL, MySQL, Redis and MongoDB, with a focus on security, scalability, and ease of use. It provides a dedicated REST API for management.

To be compatible with ridiculous versions of various specifications, we only ever parse & "handle" the authentication phase of the database protocols, ensuring that clients can connect seamlessly while maintaining security and protocol compliance. After authentication, db-agent hands off the full duplex communication to the respective database server, allowing normal operation to continue without interference.

## ClickHouse HTTP proxy

Besides the native protocol (port 9000), ClickHouse instances are reachable over the
[HTTP interface](https://clickhouse.com/docs/interfaces/http) on port 8123, which is what
the official Java client (`com.clickhouse:client-v2`), JDBC and most other drivers use.

```yaml
clickhouse_http:
  enabled: true
  bind: 0.0.0.0:8123
  tls:
    enabled: false
```

- Every request is routed on its own, so one keep-alive connection can carry requests
  for different users. Credentials are read from `X-ClickHouse-User` / `X-ClickHouse-Key`,
  `Authorization: Basic`, or the `user` / `password` URL parameters. Combining methods,
  or repeating one, is rejected (ClickHouse rejects that too).
- Credentials are checked against the route table like the native proxy does, and are
  forwarded unchanged so ClickHouse authenticates the request again.
- Suspended instances answer `403`. While an instance is write locked (import, export,
  ...), only `GET` requests and requests with `readonly=1` go through. Other requests get
  `403`, and requests that are already running are cut off when the lock is taken.
- Request and response bodies are streamed, so large `INSERT`s and `SELECT`s are never
  held in memory.
- `/ping` is answered by the proxy without credentials, for health checks.
- TLS works the same way as for the other proxies: a connection that starts with a TLS
  handshake is terminated with the configured certificate, and anything else is plain HTTP.
