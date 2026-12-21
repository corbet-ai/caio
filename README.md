# cai-o

Observation: one reading of what is left on every account's quota pool, cached
with its age. There is no background timer: readings are taken on demand and
refreshed after runs and evaluations, then stored in `observe-cache.json`
under the shared `state.lock` that also guards the slot state
(`slots.json`); the file lock is shared with the `cai-s` slots.

`SCHEMA.md` in this repository is the `cai observe --json` schema v1 contract:
the top-level object, `PoolObservation`, `WindowReading`, and `ErrorInfo`
shapes every consumer (desktop bar, web boards, optimiser) reads.
`tests/observation_cache.rs` pins the cache/lock contract from `SCHEMA.md`.

The `ErrorInfo` and `ErrorKind` shapes and the safe subprocess execution come
from `corbet-ai/caih`; this crate depends on nothing in `corbet-ai/cai`.
A copy of this crate still lives as `o/` inside `corbet-ai/cai`. That copy is
removed once `corbet-ai/cai` switches to depend on this crate instead.

## Local checks

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
ccid render --repo . --check   # the CI declaration is generated from .ci/ccid.toml
```

## Releases

Releases are declared in `.ci/release.toml` and cut on demand as a Forgejo
release (`v<version>`, forge release only), containing the `cai-o` source
archive (`cai-o-<version>-src.tar.gz`).

Licence: LGPL-3.0-only WITH LGPL-3.0-linking-exception (see `LICENSE`).
