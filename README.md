# caio

Observation: one reading of what is left on every account's quota pool, cached
with its age. There is no background timer: readings are taken on demand, then
stored in `observe-cache.json` under the shared `state.lock` that also guards the
slot state (`slots.json`); the file lock is shared with the `cais` slots. A reading
is as old as the question: a plan can take 20 seconds to answer, and what others used
up meanwhile may be missing in it.

The cache holds the last reading only. Every reading that was taken is also added to
`quota.jsonl`, one line each, in the form of a `PoolObservation` of `SCHEMA.md`: how fast a plan is
used up, and when it was used unlike before, shows only in many of them.

## The `caio` command

```
caio observe --targets FILE [--max-age SECS] [--timeout SECS] [--state-dir DIR] [--json]
caio cache-status [--state-dir DIR] [--json]
```

`observe` reads every pool in the targets file and keeps the readings in the
cache. `--max-age` reuses a cached reading no older than that (default `0`: read
anew). With `--json` it prints the observation snapshot of `SCHEMA.md`, otherwise a table.
A pool that could not be read is reported in the output and does not fail the command.

A command that ends with an error is asked once more, because one broken connection is enough for
that. Its time limit (`timeout_secs`, 300 if not named, or `--timeout` for all of them) is only
there for a command that would never end: cut off while it still works, it leaves the plan unknown,
and an order is refused although there is enough.

`cache-status` runs no observer, takes no lock and creates nothing. It shows the cached readings
with their age and the offers marked exhausted; with `--json` it prints the
cache document (schema version 2).

Exit codes: `0` success, `1` failure (also a refused targets file), `2` wrong
usage. The state directory is `--state-dir`, else `$XDG_STATE_HOME/cai`, else
`$HOME/.local/state/cai`, else `.cai-state`.

The targets file is a JSON array with one object per pool. All fields are
required except those in `observer`, unknown fields are refused, and a pool may
appear only once:

```json
[
  {
    "account": "main",
    "vendor": "example",
    "pool": "main/models",
    "unit": "percent",
    "capacity": 100,
    "protected_reserve": 15,
    "observer": { "kind": "command", "argv": ["read-quota"] }
  }
]
```

`observer.kind` is `none`, `codexbar`, `agy-usage`, `ccusage`, `opencode-stats`
or `command`; `provider`, `group`, `argv` and `timeout_secs` are the fields of
`ObserverConfig` in `src/lib.rs`.

## Plans that only their own program shows

`limits/plan-limits` reads what is left of a plan where the plan's own program has it. It asks
nothing over the network and touches no key, and prints the lines the `command` observer reads
(`"argv": ["plan-limits", "codex"], "group": "Codex"`).

| Plan | Command | Where the numbers come from |
|---|---|---|
| Codex | `plan-limits codex` | Codex writes them into its session files with every answer |
| Claude | `plan-limits claude [ACCOUNT]` | Claude Code tells them to its status line command with every answer; `plan-limits keep` is such a command, shows nothing and keeps the last ones |

For Claude, set `plan-limits keep` as the `statusLine` command in Claude Code's settings. An account
is named after its config directory (`CLAUDE_CONFIG_DIR`), and without one it is `default`. The
numbers are as new as the last answer on this computer. What another computer uses of the same plan
is not in them, so such a plan needs a reserve.

## What others read

`SCHEMA.md` in this repository is the `cai quota --json` schema v1 contract:
the top-level object, `PoolObservation`, `WindowReading`, and `ErrorInfo`
shapes every consumer (desktop bar, web boards, optimiser) reads.
`tests/observation_cache.rs` pins the cache/lock contract from `SCHEMA.md`.

The `ErrorInfo` and `ErrorKind` shapes and the safe subprocess execution come
from `corbet-ai/caih`; this crate depends on nothing in `corbet-ai/cai`, which
is built on it.

## Local checks

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
ccid render --repo . --check   # the CI declaration is generated from .ci/ccid.toml
```

## Releases

Releases are declared in `.ci/release.toml` and cut on demand as a Forgejo
release (`v<version>`, forge release only), containing the `caio` program as a
static x86_64 Linux binary (`caio-v<version>-x86_64-unknown-linux-musl`) and
the source archive (`caio-<version>-src.tar.gz`).

Licence: LGPL-3.0-only WITH LGPL-3.0-linking-exception (see `LICENSE`).
