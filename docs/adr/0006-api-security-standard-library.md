# ADR 0006: API security with PyJWT and the standard library

- Status: Accepted. Original entry: D16.

## Decision

- HS256 JWTs via PyJWT, which is already a transitive dependency.
- Passwords hashed with scrypt from `hashlib`.
- An in-process sliding-window rate limiter.
- Roles viewer, analyst, admin and service. Service tokens for automation are minted from the same secret.
- An audit log of every mutating request.

## Consequences

- Without passlib or slowapi there are fewer packages to audit.
- The rate limiter is per process, so each API replica (on AWS, ADR 0011) would allow the full rate.
  WAF's per-IP rule is the shared limit there.
