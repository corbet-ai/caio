//! `caio`: read the quota pools a targets file declares, and show the cache of those readings.

use std::collections::HashSet;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use caio::{
    CacheFile, DEFAULT_MAX_AGE_SECS, ObservationStatus, ObserverConfig, PoolObservation,
    PoolTarget, now_secs, observe_all, read_cache, time,
};
use clap::{Parser, Subcommand};
use serde::Deserialize;

/// Read what is left on each quota pool, cached with its age.
#[derive(Parser)]
#[command(name = "caio", version)]
struct Cli {
    /// State directory [default: $XDG_STATE_HOME/cai, else $HOME/.local/state/cai]
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Read every pool in the targets file
    Observe {
        /// JSON array of the pools to read
        #[arg(long, value_name = "FILE")]
        targets: PathBuf,
        /// Reuse cached readings younger than this many seconds (0 reads anew)
        #[arg(long, value_name = "SECS", default_value_t = 0)]
        max_age: u64,
        /// Time limit for each observer command, instead of its declared one
        #[arg(long, value_name = "SECS")]
        timeout: Option<u64>,
        /// Print the observation snapshot, schema version 1
        #[arg(long)]
        json: bool,
    },
    /// Show the cached readings without reading anything
    CacheStatus {
        /// Print the cache document itself
        #[arg(long)]
        json: bool,
    },
}

/// One entry of the targets file.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    account: String,
    vendor: String,
    pool: String,
    unit: String,
    capacity: f64,
    protected_reserve: f64,
    observer: ObserverConfig,
}

/// The entries of a targets file. The file is the caller's own: a field this command does not
/// know is a mistake there, also inside `observer`, which others read more leniently.
fn parse_targets(text: &str) -> Result<Vec<Target>> {
    let mut unknown = None;
    let mut json = serde_json::Deserializer::from_str(text);
    let targets = serde_ignored::deserialize(&mut json, |path| {
        unknown.get_or_insert_with(|| path.to_string());
    })?;
    json.end()?;
    if let Some(field) = unknown {
        bail!("unknown field at {field}");
    }
    Ok(targets)
}

fn load_targets(path: &Path) -> Result<Vec<PoolTarget>> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read targets {}", path.display()))?;
    let targets =
        parse_targets(&text).with_context(|| format!("malformed targets {}", path.display()))?;
    let mut pools = HashSet::new();
    for target in &targets {
        for (name, value) in [
            ("account", &target.account),
            ("vendor", &target.vendor),
            ("pool", &target.pool),
            ("unit", &target.unit),
        ] {
            if value.is_empty() {
                bail!("targets {}: empty {name}", path.display());
            }
        }
        // The cache is keyed by pool: a second entry would overwrite the first.
        if !pools.insert(target.pool.as_str()) {
            bail!("targets {}: pool {:?} twice", path.display(), target.pool);
        }
        for (name, value) in [
            ("capacity", target.capacity),
            ("protected_reserve", target.protected_reserve),
        ] {
            if value < 0.0 {
                bail!(
                    "targets {}: negative {name} on pool {:?}",
                    path.display(),
                    target.pool
                );
            }
        }
    }
    Ok(targets
        .into_iter()
        .map(|t| PoolTarget {
            account: t.account,
            vendor: t.vendor,
            pool: t.pool,
            unit: t.unit,
            capacity: t.capacity,
            protected_reserve: t.protected_reserve,
            max_age_secs: DEFAULT_MAX_AGE_SECS,
            observer: t.observer,
        })
        .collect())
}

/// The state directory `cai` and `cais` use too, so that all of them see one cache.
fn state_dir(explicit: Option<PathBuf>) -> PathBuf {
    if let Some(dir) = explicit {
        return dir;
    }
    for (variable, below) in [("XDG_STATE_HOME", "cai"), ("HOME", ".local/state/cai")] {
        if let Ok(value) = std::env::var(variable)
            && !value.trim().is_empty()
        {
            return PathBuf::from(value).join(below);
        }
    }
    PathBuf::from(".cai-state")
}

fn number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        format!("{value:.1}")
    }
}

fn left(pool: &PoolObservation) -> String {
    match pool.left {
        Some(value) if pool.unit == "percent" => format!("{}%", number(value)),
        Some(value) => format!("{} {}", number(value), pool.unit),
        None => match pool.status {
            ObservationStatus::Error => match pool.error {
                Some(error) => format!("error: {error}"),
                None => "error".to_owned(),
            },
            ObservationStatus::ActivityOnly => "activity only".to_owned(),
            ObservationStatus::NoMeter => "no meter".to_owned(),
            ObservationStatus::Ok => "-".to_owned(),
        },
    }
}

/// Columns two spaces apart, the header first.
fn table<const N: usize>(header: [&str; N], rows: &[[String; N]]) -> String {
    let mut width = header.map(|cell| cell.chars().count());
    for row in rows {
        for (width, cell) in width.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let line = |cells: [&str; N]| {
        let cells: Vec<String> = cells
            .iter()
            .zip(width)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect();
        format!("{}\n", cells.join("  ").trim_end())
    };
    let mut text = line(header);
    for row in rows {
        text.push_str(&line(row.each_ref().map(String::as_str)));
    }
    text
}

/// Write the whole answer. A reader that stops early (`| head`) is not a failure.
fn emit(text: &str) -> Result<()> {
    let mut out = std::io::stdout().lock();
    match out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
        Err(error) if error.kind() != ErrorKind::BrokenPipe => {
            Err(error).context("cannot write to stdout")
        }
        _ => Ok(()),
    }
}

fn status_of(cache: &CacheFile) -> String {
    let now = now_secs();
    let mut pools: Vec<_> = cache.entries.iter().collect();
    pools.sort_by_key(|(pool, _)| pool.as_str());
    let rows: Vec<[String; 5]> = pools
        .into_iter()
        .map(|(pool, entry)| {
            let status = match (entry.status, entry.error) {
                (ObservationStatus::Ok, _) => "ok".to_owned(),
                (ObservationStatus::NoMeter, _) => "no meter".to_owned(),
                (ObservationStatus::ActivityOnly, _) => "activity only".to_owned(),
                (ObservationStatus::Error, Some(error)) => format!("error: {error}"),
                (ObservationStatus::Error, None) => "error".to_owned(),
            };
            [
                pool.clone(),
                status,
                entry.source.as_str().to_owned(),
                format!("{}s", now.saturating_sub(entry.observed_epoch)),
                entry.seq.to_string(),
            ]
        })
        .collect();
    let mut text = table(["pool", "status", "source", "age", "seq"], &rows);

    let mut offers: Vec<_> = cache
        .exhausted_offers
        .iter()
        .filter(|(_, offer)| now < offer.until_epoch)
        .collect();
    offers.sort_by_key(|(key, _)| key.as_str());
    if !offers.is_empty() {
        let rows: Vec<[String; 3]> = offers
            .into_iter()
            .map(|(key, offer)| {
                [
                    key.clone(),
                    time::format_rfc3339(offer.until_epoch),
                    offer.reason.as_str().to_owned(),
                ]
            })
            .collect();
        text.push('\n');
        text.push_str(&table(["exhausted offer", "until", "reason"], &rows));
    }
    text
}

fn run(cli: Cli) -> Result<()> {
    let state_dir = state_dir(cli.state_dir);
    match cli.command {
        Command::Observe {
            targets,
            max_age,
            timeout,
            json,
        } => {
            let targets = load_targets(&targets)?;
            let snapshot = observe_all(&targets, &state_dir, max_age, timeout, None)?;
            if json {
                return emit(&format!("{}\n", serde_json::to_string_pretty(&snapshot)?));
            }
            let rows: Vec<[String; 6]> = snapshot
                .pools
                .iter()
                .map(|pool| {
                    [
                        pool.account.clone(),
                        pool.pool.clone(),
                        left(pool),
                        pool.resets_at.clone().unwrap_or_else(|| "-".to_owned()),
                        format!("{}s", pool.age_secs),
                        pool.source.clone(),
                    ]
                })
                .collect();
            emit(&table(
                ["account", "pool", "left", "resets", "age", "source"],
                &rows,
            ))?;
        }
        Command::CacheStatus { json } => {
            // Asking takes no lock: it creates nothing and works where nothing can be written.
            let cache = read_cache(&state_dir)?;
            if json {
                emit(&format!("{}\n", serde_json::to_string_pretty(&cache)?))?;
            } else {
                emit(&status_of(&cache))?;
            }
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    // Wrong usage exits 2 inside `parse`.
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("caio: {error:#}");
            ExitCode::FAILURE
        }
    }
}
