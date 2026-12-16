# Continuous integration and npm releases

## Checks

Pull requests, merge queues and pushes to `dev` or `main` run the CI and
integration workflows. The same workflows gate new npm publications at the
tagged commit. CI runs lint, the package build, the DevTools type check,
tests and both CommonJS and ESM smoke tests on Node.js 24 and 26 with NestJS
11 and 12. The Node.js 26 / NestJS 12 job also tests the release policy and
validates the packaged CLI, entry points and dashboard files.

Integration tests use disposable PostgreSQL, Kafka, Redis, JetStream and
etcd instances. CI also runs CodeQL, Gitleaks and a dependency review on pull
requests. The review reports failures in the check summary.

## Rust interoperability

Before each new npm publication, [Rust interoperability](../.github/workflows/rust-interop.yml)
checks the SHA-256 of the exact tarball passed to the publishing job. It runs
the [Rust 2.8.1 interoperability test](https://github.com/ARyaskov/nevo-messaging-rs/blob/5b240b2658aa31880e43de434d4f67e51e45e283/tests/interop.rs)
against that unpacked package on a live NATS server. Node.js and Rust each act
as client and server. The test covers RPC, events, scatter replies, contract
discovery, errors, idempotency, MessagePack, JSON and compression.

A failed or skipped exchange blocks publication. A duplicate tag or release
event for an identical published archive skips the checks and the upload.
To test a branch without publishing, open **Rust interoperability** in
GitHub Actions and select **Run workflow**. This builds a fresh archive from
the selected revision and exercises the same download and checksum checks.
When updating the Rust baseline, review the pinned checkout, toolchain and
test assertions together, then run the workflow manually.

## Dependency audits

The [audit workflow](../.github/workflows/audit.yml) checks the committed
`pnpm-lock.yaml` against the [npm advisory database](https://pnpm.io/cli/audit).
It runs through CI on Mondays and independently on the other six days.
Registry failures fail the check. npm bulk advisories use GHSA identifiers,
including for advisories associated with CVEs.

- `pnpm audit --audit-level=moderate` checks the entire dependency tree.
- `pnpm audit --prod --audit-level=low` checks production dependencies.

## One-time setup

1. Land [publish.yml](../.github/workflows/publish.yml) in
   `ARyaskov/nevo-messaging` before creating a release tag.
2. Configure the GitHub environment `npm` to allow only release tags.
   Restrict tag creation to release maintainers. Add required reviewers
   if publication needs manual approval.
3. In the [npm package settings](https://www.npmjs.com/package/@riaskov/nevo-messaging/access),
   add a [GitHub Actions trusted publisher](https://docs.npmjs.com/trusted-publishers/).

| npm field | Value |
| --- | --- |
| Organization or user | `ARyaskov` |
| Repository | `nevo-messaging` |
| Workflow filename | `publish.yml` |
| Environment name | `npm` |
| Allowed actions | Allow direct `npm publish` |

The publishing job runs on a GitHub-hosted runner using the npm CLI bundled
with Node.js 26. Only this job receives `id-token: write`. It verifies the
artifact checksum and publishes the tarball with provenance and lifecycle
scripts disabled. It does not check out the project or install dependencies.
No npm token secret is needed.

## Release procedure

Commit the new `package.json` version and tag that commit. Either push the
version tag or publish a GitHub Release for it. **Pushing the tag alone can
publish the package**, even if a related GitHub Release is still a draft.
A release uses the version in the archive and does not bump it.

| Package version | Accepted tags | npm channel |
| --- | --- | --- |
| `2.8.1` | `v2.8.1` or `2.8.1` | `latest` |
| `2.8.1-rc.1` | `v2.8.1-rc.1` or `2.8.1-rc.1` | `next` |

For a prerelease, use a prerelease version before pushing the tag. The
GitHub prerelease checkbox alone cannot redirect a previous tag push.
Build metadata is unsupported. To promote a prerelease, publish a new
stable version.

Runs for the same version are serialized. npm may accept an upload several
minutes before its public registry serves the version. After the upload, a
read-only job holds the queue for up to 15 minutes while it checks the
published SHA-512 integrity against the exact archive. If confirmation times
out, check npm before retrying. The confirmation job never uploads a package.

A second event checks the npm
SHA-512 integrity value. Identical bytes skip publication. Different bytes
for an existing version fail the run. Investigate the mismatch and release
a new version if needed. After a transient failure, rerun the full workflow
to recheck registry state and rebuild the artifact.
