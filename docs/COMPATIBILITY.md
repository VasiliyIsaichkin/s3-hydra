# S3 API compatibility

Client traffic uses SigV4. The gateway supports header signatures, ordinary
presigned GET/PUT/UploadPart and signed streaming on supported framing.
Presigned `aws-chunked` returns 501. A transfer without a determinable
length can return 411. The management and S3 credentials serve different
interfaces.

Standard paths include PUT, GET, HEAD, LIST, DELETE, Copy, single ranges,
conditional requests, and multipart. The supported feature set of a virtual
bucket depends on current checks for its physical sources. Capability
detection distinguishes support, missing permission, unavailable services
and unknown forms. Validate exact metadata, versioning, checksums and
multipart framing on the concrete destination pair before adopting those
features.

Use explicit endpoint, region and path-style configuration for clients that
default to AWS endpoints. AWS SDKs can calculate optional checksums by
default. If the bucket's demonstrated checksum forms require it, test a client
profile with `AWS_REQUEST_CHECKSUM_CALCULATION=WHEN_REQUIRED` and
`AWS_RESPONSE_CHECKSUM_VALIDATION=WHEN_REQUIRED` before using it in production.
A rejected optional checksum is a separate result from ordinary I/O.

In the local MinIO matrix, ordinary AWS SDK and CLI uploads using optional
request checksums transferred the expected bytes. GetObject with
`ChecksumMode=ENABLED` did not return the stored checksum for an ordinary PUT
through Hydra. The same native calls on MinIO returned the checksum. Treat
that response field as unavailable for ordinary PUT in this release.

Writes fan out. Reads use the configured primary and then eligible replicas
in order. The service checks revision identity and does not report an older
copy as current. On an unknown native write outcome, check the operation's
durable status before retrying a mutation. Backup users should verify a
complete read-back and restore using disposable buckets.
