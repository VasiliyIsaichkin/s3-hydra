# s3-hydra

s3-hydra is an S3-compatible gateway that keeps copies of application data
across independent object stores. An application uses one endpoint, one
logical bucket, and one set of access keys. Providers retain the application
object keys. PostgreSQL holds the catalog, authorization, and replication
work. Acknowledge a write after one verified durable copy and a local PG
commit. Repair catches up remaining copies.

- [Deployment and configuration](docs/DEPLOYMENT.md)
- [S3 API compatibility](docs/COMPATIBILITY.md)
- [Management API](docs/contracts/management.openapi.yaml)
- [Peer replication protocol](docs/contracts/replication.proto)
- [Releases](docs/RELEASING.md)

The image for each release includes the management UI. Keep the management
origin private and configure a verified TLS route to each application
listener.

## Build from source

Use the Rust toolchain in `rust-toolchain.toml` and Bun 1.4.4.

```sh
bun install --frozen-lockfile --ignore-scripts
bun run build:ui
cargo build --release --locked --features embedded-ui
bun run release:check
```

For the Linux container use `docker build -t s3-hydra:v0.1.0 .`. Start with
the [Helm configuration example](charts/s3-hydra/README.md). The licence for
s3-hydra is [MIT](LICENSE). Dependency texts are in the
[third-party notices](docs/licenses/THIRD-PARTY-NOTICES.txt).
