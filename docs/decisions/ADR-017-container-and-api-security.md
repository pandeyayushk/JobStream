# ADR-017: Container and Management API Security Boundary

- **Status:** Accepted and implemented for the local Docker Compose deployment in Step 8; API bearer authentication and container smoke tests are verified. Target-environment release validation remains operational work.
- **Date:** 2026-12-04
- **Deciders:** JobStream maintainers

## Context

The operator API binds to loopback by default. Phase 10 adds an optional bearer-token gate and permits non-loopback binding only when a token is configured and the operator also opts in explicitly. Step 8 adds a container topology verified through local Docker build, Compose validation, and Redis/API/Scheduler/provider-backed Worker smoke tests. Exposing management routes or Redis beyond trusted network boundaries would create an administrative security risk.

## Decision

Keep the API loopback-bound by default. When configured, a single bearer token protects all management routes and readiness; liveness remains unauthenticated. For backward-compatible local development, a loopback listener with no configured token remains unauthenticated. Compare fixed-length token digests, source the token from exactly one of `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE`, and never accept secrets in command-line arguments, URLs, or cookies. Reject non-loopback binding unless both a token and explicit `--allow-remote` opt-in are present. Do not trust forwarded identity headers.

Terminate TLS at a trusted reverse proxy/ingress; the API itself does not promise TLS. Restrict proxy-to-API and application-to-Redis traffic to private networks. Do not publish Redis ports in the default Compose topology. Use Redis authentication/ACLs, non-root containers, pinned base image versions, and mounted secret files where deployment tooling supports them. Keep existing request-size limits and sanitized error responses.

Bearer authentication does not make unrestricted public exposure safe by itself. TLS must terminate at a trusted reverse proxy or ingress, and network paths to a remote listener must be restricted to trusted proxies. Authorization headers must be redacted from proxy/application logs. JobStream does not implement TLS termination, proxy identity authentication, or rate limiting. Token rotation and audit/log policy remain operator responsibilities.

## Alternatives considered

- **Expose the unauthenticated API and rely only on a warning:** rejected for remote deployments.
- **Implement TLS and a full identity provider inside the first API hardening increment:** deferred; increases scope and duplicates mature proxy/identity systems.
- **Put passwords/tokens in Compose environment literals or CLI arguments:** rejected because they are easy to expose through process inspection, shell history, manifests, or logs.
- **Trust proxy-provided identity from arbitrary sources:** rejected; headers are forgeable unless network access is restricted to the trusted proxy.

## Consequences

- Remote management requires token provisioning and rotation plus a trusted TLS/network boundary.
- Local loopback use remains simple.
- Health probes require a deliberately documented unauthenticated/credentialed policy.
- Container deployment must ensure secrets are not copied into images, source control, logs, or diagnostic output.

## Implementation notes

Phase 10 Step 7 implements environment/file token loading, mutual-exclusion and value validation, digest-only configuration representation, centralized route checks, sanitized 401 responses with `WWW-Authenticate`, and the remote-binding gate. Readiness requires a token when one is configured; liveness does not. Step 8 adds pinned multi-stage image and Compose files with private Redis networking, AOF volume, file-backed local secrets, and an opt-in plugin-dependent Worker. The local container smoke test passed, including Worker completion using a test-only provider and persistence across Redis container recreation. TLS termination, rate limiting, and proxy identity handling remain unimplemented; local tests do not certify an operator's deployment.
