# Release s3-hydra

The package version in `Cargo.toml` is authoritative. A release uses a Git
tag of the form `vMAJOR.MINOR.PATCH`. A SemVer prerelease such as
`v0.2.0-rc.1` is supported. The Helm chart's own version omits the `v`,
and its `appVersion` is the full image tag. OCI tags use the SemVer fields
without build metadata.

```sh
bun run release:version -- 0.1.1
bun run release:check -- v0.1.1
bun test tools/release/version.test.ts
```

The version command updates the package entry in Cargo.lock without updating
dependencies. It synchronizes the Helm versions and workspace metadata. Review
the result and land the release commit on `master`. Wait for a successful
Verify run for that exact commit. Create a signed or annotated Git tag
at the verified commit and push the new tag once.

The release workflow checks the tag and builds a Linux image with an embedded
UI. It runs the built image against a disposable TLS PostgreSQL instance,
packages the Helm chart, and retains the tested candidate for 14 days.
Publication compares existing artifacts with the saved candidate. After a
transient publication failure rerun the failed job while that candidate is
available. It verifies already-uploaded content and publishes missing
artifacts. The GitHub release records both OCI digests and the Git revision. Verify
anonymous pulls of both artifacts with an empty registry login before using the
version in GitOps. Keep published Git tags and package versions immutable.
Use a subsequent patch for any change.

For a fresh checkout, install the separate contract-generator lockfile before
running the generated-client checks:

```sh
bun install --cwd tools/contracts --frozen-lockfile --ignore-scripts
bun run check:generated
```
