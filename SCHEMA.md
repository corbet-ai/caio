# `cai quota --json` Schema (v1)

This JSON document is the single observation interface consumed by the desktop bar, web boards, and
the optimiser. No background timer runs inside `cai`: readings are taken on demand, by `cai quota` or
by an order that has to know what is left, then cached in `<state_dir>/observe-cache.json` (internal
cache schema version `2`; older versions are discarded on load, never migrated) under the shared
exclusive file lock (`<state_dir>/state.lock`) that also guards `<state_dir>/slots.json`. Order is
tracked by a per-pool sequence number (`seq`) incremented under the lock at every publish. The
cache stores only numeric balances, sequence numbers, parsed Unix epochs, and fixed enums; labels
and RFC 3339 timestamps are always derived at read-out.

`<state_dir>/quota.jsonl` keeps every reading that was taken, one `PoolObservation` a line.

## Top-level object

| Field | Type | Description |
|---|---|---|
| `schema_version` | integer | Always `1` for this contract. |
| `generated_at` | string (RFC 3339 UTC) | Time this snapshot was assembled (always `>= observed_at` for every pool). |
| `pools` | array of `PoolObservation` | One entry per declared account pool. |

## `PoolObservation`

| Field | Type | Description |
|---|---|---|
| `account` | string | Account id from `a/<account>.toml`. |
| `vendor` | string | Vendor id from `v/<vendor>.toml`. |
| `pool` | string | Globally unique pool id (shared pools named once). |
| `unit` | string | Unit of `capacity`, `protected_reserve`, and `left` (`percent`, `slots`, `requests`, `usd`). |
| `capacity` | number | Full pool capacity in `unit`. |
| `protected_reserve` | number | Minimum remaining balance reservations must never dip below. |
| `left` | number \| null | Binding (lowest) remaining balance across `windows`, or `null` when unavailable. |
| `resets_at` | string \| null | Canonical RFC 3339 UTC reset time of the binding window (or first window with one when none has `left`), or `null` if absent or unparsable. |
| `observed_at` | string (RFC 3339 UTC) | Effective time of the reading: when the plan was asked, not when it had answered (`min(provider_updated_at, asked_at)` when the provider reports a valid timestamp, otherwise `asked_at`). |
| `age_secs` | integer | Exact seconds elapsed: `generated_at - observed_at`. |
| `source` | string | Reader that produced the reading: `codexbar`, `agy-usage`, `ccusage`, `opencode-stats`, `command`, or `none`. |
| `status` | string | One of `ok`, `no_meter`, `activity_only`, `error`. |
| `windows` | array of `WindowReading` | Individual quota windows reported for this pool. |
| `error` | `ErrorInfo` \| null | Structured error object when `status` is `error`; omitted when absent. |

## `WindowReading`

| Field | Type | Description |
|---|---|---|
| `label` | string | Deterministic label derived from our own `pool` id (`<pool>#1`, `<pool>#2`, ...), never copied from the observed tool. |
| `meter` | string \| null | Optional closed meter kind (`week`, `five-hour`, `day`, `session`), derived strictly by classification; omitted when unrecognized. |
| `left` | number \| null | Remaining amount in `unit`, or `null` if the source tracks activity only. |
| `resets_at` | string \| null | Canonical RFC 3339 UTC reset timestamp, or `null` if absent or unparsable. |

## `ErrorInfo`

| Field | Type | Description |
|---|---|---|
| `kind` | string (enum) | Fixed error category (`start_failed`, `timed_out`, `non_zero_exit`, `killed_by_signal`, `rate_limit`, `payment_required`, `quota_exceeded`, `auth_error`, `network_error`, `unparsable`, `observer_missing_binary`, `observer_misconfigured`, `observer_task_failed`, `observer_provider_missing`, `observer_group_missing`, `observer_provider_error`, `observer_refresh_failed`, ...). A kind added later is read as `other` and written back under its name; `unsupported` is read, and written as `harness_error` until every reader knows it. |
| `exit_code` | integer \| null | Process exit code when applicable; omitted when absent. |
| `length` | integer \| null | Byte length of unparsable output when `kind == "unparsable"`; omitted when absent. |

## Security and compatibility rules

- Free text from an observer, harness, or model never enters the cache, JSON output, or stdout.
- Reset timestamps are parsed strictly as RFC 3339 and reformatted as UTC, or dropped to `null`.
- Unparsable observer output is recorded strictly as `{"kind": "unparsable", "length": N}`.
- Fields listed above will not be renamed or change type within `schema_version = 1`.
- Additive optional fields may be introduced; consumers should ignore unknown fields.
