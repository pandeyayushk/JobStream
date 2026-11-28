# ADR-017: Container and Management API Security Boundary

- **Status:** Proposed for Phase 10; pending implementation review
- **Date:** 2026-11-29
- **Deciders:** JobStream maintainers

## Context

The Phase 9 API has no built-in authentication. It binds to loopback by default and requires explicit opt-in for a non-loopback address. Phase 10 proposes containerized API, Worker, scheduler, and Redis processes. Exposing the management API or Redis directly would create an unauthenticated administrative surface.

## Decision

Keep the API loopback-bound by default. Before recommending remote API access, add bearer-token authentication to every management route, compare tokens without content-dependent early exit, source secrets from environment or mounted secret files, and never accept secrets in command-line arguments or URLs. Keep liveness unauthenticated; readiness access policy must be explicit. Do not trust forwarded identity headers unless the listener is reachable only from the configured trusted proxy.

Terminate TLS at a trusted reverse proxy/ingress; the API itself does not promise TLS. Restrict proxy-to-API and application-to-Redis traffic to private networks. Do not publish Redis ports in the default Compose topology. Use Redis authentication/ACLs, non-root containers, pinned base image versions, and mounted secret files where deployment tooling supports them. Keep existing request-size limits and sanitized error responses.

Bearer auth does not make unrestricted public exposure safe by itself. Network restrictions, TLS, secret rotation, proxy trust, rate limiting, and audit/log policy remain explicit deployment concerns.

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

Authentication, secret-file support, Compose topology, and proxy guidance require tests. Do not implement them as part of Phase 10 Step 0.
