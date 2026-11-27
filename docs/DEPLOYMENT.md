# Deploy s3-hydra

The [Helm chart](../charts/s3-hydra/README.md) is available both in the source
tree and as an OCI artifact. Configure a dedicated PostgreSQL database with
TLS, distinct migration and runtime logins named `hydra_migration` and
`hydra_runtime`, and a trusted CA. The migration login owns the database.
The runtime login uses the grants created by the migrations. The first
deployment runs `migrate`, then `bootstrap-admin`, then `serve`.

The chart makes the installation and site UUIDs explicit. Reuse these UUIDs
on restart and when adding replicas in the same site. Each Pod uses its own
UUID. Management, S3, operations, and optional mTLS peer traffic use separate
ports. Cluster readiness concerns the service and local state. Check
inventory, replica convergence, and permissions from the management UI
before routing clients to a logical bucket.

Deliver DSNs, the AES keyring, and bootstrap credentials through a trusted
secret injector. Supply paths and env references in the chart. Import each
provider credential with management API or UI. Keep the keyring across
restarts and keep old decrypting keys through approved key rotation.

Use two distinct verified HTTPS hosts for S3 and management. S3 proxies
preserve the signed Host, path and query and stream requests. Management
proxies stream SSE. The path-style S3 endpoint is simplest, and
virtual-hosted clients require DNS, certificates, and configured host suffixes.

During rollback retain PostgreSQL, the keyring, and the replication journal.
A durable primary copy and an acknowledged client operation are separate
from replica convergence. Recovery can require the remaining A/B copy and
a consistent catalog. Refer to the [S3 compatibility guide](COMPATIBILITY.md)
before setting client-side retries.
