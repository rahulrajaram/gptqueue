# Security policy

## Reporting a vulnerability

Please do **not** open a public issue for a security problem.

Use GitHub's private vulnerability reporting for this repository:
**Security -> Advisories -> Report a vulnerability**
(https://github.com/rahulrajaram/gptqueue/security/advisories/new).

Include the affected version/commit, a description, and a minimal reproduction. We will
acknowledge the report and coordinate a fix and disclosure.

## Supported versions

Two lines are distinguished here:

- **Published releases:** security fixes are applied to the latest published
  `0.1.x` release.
- **Release candidate:** `0.2.0` on `master` is a release candidate, not a
  published release, and receives fixes while it is under review. Anything not
  published is not covered by a support commitment.

Older snapshots are not maintained.

## Scope notes for operators

- GPTQueue binds its HTTP transport to loopback by default. If you expose it, put an
  authenticating reverse proxy in front of it; the built-in token auth is optional.
- In opt-in **daemon mode** (`GPTQUEUE_DAEMON_URL`) the daemon is the single entry point that
  talks to Redis. Two things follow, and neither is a substitute for the other:
  - the boundary is the **local user account**: on a loopback bind the token is optional, so any
    process running as that user can reach the daemon's `/mcp` (and `/health` is
    unauthenticated);
  - the thin client's catalog check (tool names **and** wire-visible input schemas) is a
    **build-integrity** check — it detects version skew and "this is not this build" — it is
    **not** authentication: a local impostor that mimics the catalog is not distinguishable, and
    the client presents no secret to the daemon.
  The practical gain is narrower exposure: agents no longer need `REDIS_URL`, so Redis
  credentials live only in the daemon's environment instead of every agent's. Point agents at a
  daemon you started yourself, and confirm its startup banner or `/health` before doing so.
- Older release lines are not maintained.
- Redis is a trust boundary. Do not expose an unauthenticated Redis instance to a network.
- Never commit credentials, personal data, or private paths. The repository's CI and
  contribution rules expect hermetic tests.
