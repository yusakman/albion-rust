#![cfg_attr(
    all(windows, any(feature = "desktop", feature = "desktop-lite")),
    windows_subsystem = "windows"
)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use albion_rust_capture::{
    Attempt, CaptureError, CaptureOptions, Datagram, DeviceMonitor, LiveSource, OfflineOptions,
    OfflineSource, RestartPolicy, StopFlag, list_devices, supervise,
};
use albion_rust_core::config::Config;
use albion_rust_core::{ReadApiHost, ServerId, UploadHost, logging, paths};
use albion_rust_market::{
    BoardQuery, DEFAULT_CITIES, PriceSource, TaxConfig, analyze, build_board, format_share,
};
use anyhow::Context;
use clap::{Parser, Subcommand};
use tracing::warn;

#[derive(Debug, Parser)]
#[command(name = "albion-rust", version, about)]
struct Cli {
    #[arg(long, env = "ALBION_RUST_CONFIG", global = true)]
    config: Option<PathBuf>,
    #[arg(long, global = true)]
    verbose: bool,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Print the active configuration (merged with defaults).
    Config,
    /// Resolve and print the default config path.
    Path,
    /// Show the resolved endpoints for each supported server.
    Servers,
    /// List available capture devices.
    Devices,
    /// Capture live UDP datagrams on port 5056.
    Capture {
        #[arg(long)]
        device: Option<String>,
        #[arg(long)]
        filter: Option<String>,
        #[arg(long)]
        count: Option<u64>,
        #[arg(long)]
        seconds: Option<u64>,
    },
    /// Replay a pcap file and report datagram counts.
    Replay {
        pcap: PathBuf,
        #[arg(long)]
        count: Option<u64>,
        #[arg(long)]
        seconds: Option<u64>,
        #[arg(long)]
        json: Option<PathBuf>,
    },
    /// Replay a pcap file and dump decoded Photon/Protocol18 messages.
    DumpPacket {
        pcap: PathBuf,
        #[arg(long)]
        count: Option<u64>,
        #[arg(long)]
        json: Option<PathBuf>,
        /// Print only canonical message lines (no summary); for golden diffs.
        #[arg(long)]
        canonical: bool,
        /// Compare canonical output against a golden file; exit non-zero on drift.
        #[arg(long)]
        check: Option<PathBuf>,
        /// Write decoded market-order observations into this SQLite database.
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// Read locally observed market orders for an item.
    Orders {
        /// Item type id to query, e.g. `T4_BAG` or `T6_CAPEITEM_MORGANA@3`.
        #[arg(long)]
        item: String,
        /// Enchantment level 0-4 (matches the `@N` suffix capture stores).
        #[arg(long)]
        enchant: Option<i64>,
        /// Restrict to a single location id.
        #[arg(long)]
        location: Option<String>,
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Emit JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Read locally observed market price history for an item.
    Histories {
        /// Albion item id to query (numeric), e.g. `2006`.
        #[arg(long)]
        item: i64,
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Emit JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Read locally observed gold prices.
    Gold {
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Emit JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Print local session, store, and upload-queue status.
    Status {
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Emit JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Find the best city to buy/sell an item across royal cities (AODP + local).
    Best {
        /// Item unique name, e.g. `T4_SOUL`.
        #[arg(long)]
        item: String,
        /// Quality level 1-5.
        #[arg(long, default_value_t = 1)]
        quality: i64,
        /// Enchantment level 0-4 (AODP `@N` suffix).
        #[arg(long, default_value_t = 0)]
        enchant: i64,
        /// Server (west/east/europe); defaults to the config.
        #[arg(long)]
        server: Option<String>,
        /// Comma-separated city names (defaults to the royal cities + Brecilien).
        #[arg(long)]
        cities: Option<String>,
        /// Price source: `auto` (AODP + local), `aodp`, or `local`.
        #[arg(long, default_value = "auto")]
        source: String,
        /// Assume premium (4% sales tax); omit for free-to-play (8%).
        #[arg(long)]
        premium: bool,
        /// Override the AODP read API base URL (e.g. a mock server).
        #[arg(long)]
        endpoint: Option<String>,
        /// Seconds before cached AODP data is refetched.
        #[arg(long, default_value_t = 600)]
        max_age: u64,
        /// Seconds before a local observation is treated as stale (0 = keep all, the default).
        #[arg(long, default_value_t = 0)]
        max_local_age: u64,
        /// Skip the cache read (fresh data is still written back).
        #[arg(long)]
        no_cache: bool,
        /// AODP request timeout in seconds.
        #[arg(long, default_value_t = 15)]
        timeout: u64,
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Emit JSON instead of the group-chat text block.
        #[arg(long)]
        json: bool,
    },
    /// Decode a pcap, enqueue market orders, and upload them to AODP ingest.
    Upload {
        pcap: PathBuf,
        /// Override the ingest base URL (e.g. a mock server).
        #[arg(long)]
        endpoint: Option<String>,
        /// Server to upload for (west/east/europe); defaults to the config.
        #[arg(long)]
        server: Option<String>,
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Only enqueue; do not contact the network.
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        count: Option<u64>,
        /// Write a JSON summary to this path.
        #[arg(long)]
        json: Option<PathBuf>,
    },
    /// Shared-cloud sync: status, gate test, or a manual push+pull.
    Cloud {
        #[command(subcommand)]
        command: CloudCommand,
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Server to sync (west/east/europe); defaults to the config.
        #[arg(long)]
        server: Option<String>,
        /// Emit JSON instead of text (status/test only).
        #[arg(long)]
        json: bool,
    },
    /// Open the local-first desktop view (reads the local DB only; built with
    /// `live`, the window can also start capture in-process).
    #[cfg(feature = "ui")]
    Ui {
        /// SQLite database path (defaults to the app data directory).
        #[arg(long)]
        db: Option<PathBuf>,
        /// Seconds between store polls (cheap checks only; data queries are
        /// change-driven, so this is just how often new rows are noticed).
        #[arg(long, default_value_t = 5)]
        poll_seconds: u64,
    },
    #[command(hide = true)]
    SelfCheck,
}

#[derive(Debug, Subcommand)]
enum CloudCommand {
    /// Show the [cloud] config, gate state, watermarks and last-pass figures.
    Status {
        /// Also list the last five persisted sync passes (trigger, counts,
        /// watermarks before/after).
        #[arg(long)]
        last_passes: bool,
    },
    /// One authenticated round-trip against the shared project.
    Test,
    /// Push local rows and pull the partner's once, reporting the counts.
    Sync,
}

/// Subcommand used when none is given on the command line.
///
/// The desktop builds are double-clickable: with no arguments they open the
/// window instead of dumping the config to a hidden console. Other builds keep
/// the CLI default (`config`).
#[cfg(all(feature = "ui", any(feature = "desktop", feature = "desktop-lite")))]
fn default_command() -> Command {
    Command::Ui {
        db: None,
        poll_seconds: 5,
    }
}

#[cfg(not(all(feature = "ui", any(feature = "desktop", feature = "desktop-lite"))))]
fn default_command() -> Command {
    Command::Config
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    logging::install_panic_hook();
    logging::init(cli.verbose);
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        log = %logging::active_log_path()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "(stderr only)".to_string()),
        verbose = cli.verbose,
        "app_starting"
    );

    let config = load_config(cli.config.as_deref())?;
    let command = match cli.command {
        None => default_command(),
        Some(command) => command,
    };
    match command {
        Command::Config => {
            print!("{}", config.to_toml().context("encode config")?);
        }
        Command::Path => {
            let path = paths::default_config_path().context("determine config path")?;
            println!("{}", path.display());
        }
        Command::Servers => print_servers(),
        Command::Devices => print_devices(),
        Command::Capture {
            device,
            filter,
            count,
            seconds,
        } => run_capture(
            &config,
            device.as_deref(),
            filter.as_deref(),
            count,
            seconds,
        )?,
        Command::Replay {
            pcap,
            count,
            seconds,
            json,
        } => run_replay(&pcap, count, seconds, json.as_deref())?,
        Command::DumpPacket {
            pcap,
            count,
            json,
            canonical,
            check,
            db,
        } => run_dump_packet(
            &pcap,
            count,
            json.as_deref(),
            canonical,
            check.as_deref(),
            db.as_deref(),
        )?,
        Command::Orders {
            item,
            enchant,
            location,
            db,
            json,
        } => run_orders(&item, enchant, location.as_deref(), db.as_deref(), json)?,
        Command::Histories { item, db, json } => run_histories(item, db.as_deref(), json)?,
        Command::Gold { db, json } => run_gold(db.as_deref(), json)?,
        Command::Status { db, json } => run_status(&config, db.as_deref(), json)?,
        Command::Best {
            item,
            quality,
            enchant,
            server,
            cities,
            source,
            premium,
            endpoint,
            max_age,
            max_local_age,
            no_cache,
            timeout,
            db,
            json,
        } => run_best(
            &config,
            BestOptions {
                item,
                quality,
                enchant,
                server,
                cities,
                source,
                premium,
                endpoint,
                max_age,
                max_local_age,
                no_cache,
                timeout,
                db,
                json,
            },
        )?,
        Command::Upload {
            pcap,
            endpoint,
            server,
            db,
            dry_run,
            count,
            json,
        } => run_upload(
            &config,
            &pcap,
            endpoint.as_deref(),
            server.as_deref(),
            db.as_deref(),
            dry_run,
            count,
            json.as_deref(),
        )?,
        Command::Cloud {
            command,
            db,
            server,
            json,
        } => run_cloud(&config, &command, db.as_deref(), server.as_deref(), json)?,
        #[cfg(feature = "ui")]
        Command::Ui { db, poll_seconds } => run_ui(&config, db.as_deref(), poll_seconds)?,
        Command::SelfCheck => self_check(),
    }
    Ok(())
}

fn print_servers() {
    let rows: Vec<_> = ServerId::ALL
        .map(|server| {
            (
                server.name(),
                server.numeric(),
                UploadHost(server).base_url(),
                ReadApiHost(server).base_url(),
            )
        })
        .into_iter()
        .collect();
    let json = serde_json::to_string_pretty(&rows).unwrap_or_else(|_| "[]".to_string());
    println!("{json}");
}

fn print_devices() {
    match list_devices() {
        Ok(devices) => {
            for device in devices {
                let loopback = if device.is_loopback {
                    " [loopback]"
                } else {
                    ""
                };
                let desc = device.description.as_deref().unwrap_or("");
                let addrs = if device.addresses.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", device.addresses.join(", "))
                };
                println!("{}{}{} {}", device.name, loopback, addrs, desc);
            }
        }
        Err(CaptureError::LiveUnavailable) => {
            eprintln!(
                "live capture support is not built (enable the `live` feature and install Npcap/libpcap)"
            );
        }
        Err(e) => eprintln!("device list failed: {e}"),
    }
}

fn run_capture(
    config: &Config,
    device: Option<&str>,
    filter: Option<&str>,
    count: Option<u64>,
    seconds: Option<u64>,
) -> anyhow::Result<()> {
    let device = device
        .map(str::to_string)
        .or_else(|| config.capture.device.clone())
        .unwrap_or_default();
    let filter = filter.unwrap_or(&config.capture.filter).to_string();

    let source =
        LiveSource::new(device.clone(), filter.clone()).with_options(CaptureOptions::default());
    let stop = Arc::new(StopFlag::new());
    let (tx, rx) = crossbeam_channel::bounded::<Datagram>(4096);
    let fatal: Arc<Mutex<Option<CaptureError>>> = Arc::new(Mutex::new(None));

    let deadline = seconds.map(|s| Instant::now() + Duration::from_secs(s));
    let handle = {
        let source = source.clone();
        let stop = Arc::clone(&stop);
        let fatal = Arc::clone(&fatal);
        std::thread::spawn(move || {
            let policy = RestartPolicy::default();
            let mut monitor = DeviceMonitor::new(Some(source.device().to_string()));
            supervise(
                &policy,
                || stop.is_stopped(),
                |_| {
                    if let Ok(devices) = list_devices() {
                        let change = monitor.observe(&devices);
                        if let Some(hint) = change.hint() {
                            warn!("{hint}");
                        }
                    }
                    match source.run(&tx, Arc::clone(&stop), count) {
                        Ok(_) if stop.is_stopped() => Attempt::Done,
                        Ok(_) => Attempt::Restart,
                        Err(CaptureError::LiveUnavailable) => {
                            *fatal.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some(CaptureError::LiveUnavailable);
                            Attempt::Done
                        }
                        Err(error) => {
                            warn!(%error, "live capture ended; scheduling restart");
                            Attempt::Restart
                        }
                    }
                },
                std::thread::sleep,
            )
        })
    };

    let mut datagrams = 0u64;
    let mut payload_bytes = 0u64;
    loop {
        let timeout = deadline
            .map(|d| d.saturating_duration_since(Instant::now()))
            .unwrap_or(Duration::from_millis(100));
        match rx.recv_timeout(timeout) {
            Ok(datagram) => {
                datagrams += 1;
                payload_bytes += datagram.payload.len() as u64;
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    break;
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        }
    }

    stop.stop();
    drop(rx);
    let stats = handle
        .join()
        .map_err(|_| anyhow::anyhow!("capture thread panicked"))?;

    if fatal
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .take()
        .is_some()
    {
        eprintln!(
            "live capture support is not built (enable the `live` feature and install Npcap/libpcap)"
        );
        return Ok(());
    }

    let device = if source.device().is_empty() {
        source
            .resolved_device()
            .map(|device| format!("{} (auto)", device.name))
            .unwrap_or_else(|_| "(auto)".to_string())
    } else {
        source.device().to_string()
    };
    println!(
        "device={device} filter={filter:?} datagrams={datagrams} payload_bytes={payload_bytes} attempts={} restarts={}",
        stats.attempts, stats.restarts
    );
    Ok(())
}

#[derive(serde::Serialize)]
struct ReplayJson {
    file: String,
    datagrams: u64,
    payload_bytes: u64,
    packets_seen: u64,
    skipped_non_udp: u64,
    elapsed_ms: u128,
}

fn run_replay(
    pcap: &Path,
    count: Option<u64>,
    seconds: Option<u64>,
    json: Option<&Path>,
) -> anyhow::Result<()> {
    let source =
        OfflineSource::new(pcap.to_path_buf()).with_options(OfflineOptions { max_packets: count });
    let _ = seconds;
    let summary = source.replay()?;

    println!(
        "file={} packets={} datagrams={} payload_bytes={} skipped_non_udp={} elapsed_ms={}",
        pcap.display(),
        summary.packets_seen,
        summary.stats.datagrams,
        summary.stats.payload_bytes,
        summary.stats.skipped_non_udp,
        summary.elapsed.as_millis()
    );

    if let Some(json_path) = json {
        let record = ReplayJson {
            file: pcap.display().to_string(),
            datagrams: summary.stats.datagrams,
            payload_bytes: summary.stats.payload_bytes,
            packets_seen: summary.packets_seen,
            skipped_non_udp: summary.stats.skipped_non_udp,
            elapsed_ms: summary.elapsed.as_millis(),
        };
        let text = serde_json::to_string_pretty(&record).context("encode replay summary")?;
        std::fs::write(json_path, text)
            .with_context(|| format!("write {}", json_path.display()))?;
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct DumpMessageRecord {
    operation_kind: &'static str,
    operation_code: Option<u8>,
    return_code: Option<i16>,
    debug_message: Option<String>,
    params: Vec<DumpParamRecord>,
}

#[derive(serde::Serialize)]
struct DumpParamRecord {
    key: u8,
    value: String,
}

#[derive(serde::Serialize)]
struct DumpPacketJson {
    file: String,
    datagrams: u64,
    payload_bytes: u64,
    decoded_frames: u64,
    failed_frames: u64,
    encrypted_frames: u64,
    messages: Vec<DumpMessageRecord>,
    errors: Vec<String>,
}

fn run_dump_packet(
    pcap: &Path,
    count: Option<u64>,
    json: Option<&Path>,
    canonical: bool,
    check: Option<&Path>,
    db: Option<&Path>,
) -> anyhow::Result<()> {
    let source =
        OfflineSource::new(pcap.to_path_buf()).with_options(OfflineOptions { max_packets: count });
    let mut reader = source.open()?;
    let mut parser = albion_rust_photon::PhotonParser::new();
    let mut dispatcher = albion_rust_albion::Dispatcher::new();
    let mut store = match db {
        Some(path) => Some(albion_rust_store::Store::open(path).context("open observations db")?),
        None => None,
    };
    if let Some(store) = store.as_ref() {
        seed_dispatcher_from_store(&mut dispatcher, store);
    }
    let mut decoded_frames = 0u64;
    let mut failed_frames = 0u64;
    let mut encrypted_frames = 0u64;
    let mut payload_bytes = 0u64;
    let mut observations = 0u64;
    let mut records_stored = 0u64;
    let mut lines = Vec::new();
    let mut messages = Vec::new();
    let mut errors = Vec::new();

    while let Some(datagram) = reader.next_datagram()? {
        payload_bytes += datagram.payload.len() as u64;
        match parser.receive_packet(&datagram.payload) {
            Ok(report) => {
                decoded_frames += 1;
                encrypted_frames += report.encrypted_frames as u64;
                for message in report.messages {
                    lines.push(albion_rust_photon::debug_line(&message));
                    messages.push(dump_message_record(&message));

                    let produced = dispatcher.handle(&message);
                    if produced.is_empty() {
                        continue;
                    }
                    observations += produced.len() as u64;
                    if let Some(store) = store.as_mut() {
                        let observed_at =
                            albion_rust_core::clock::unix_millis(std::time::SystemTime::now());
                        records_stored += store.insert_observations(&produced, observed_at)? as u64;
                    }
                }
            }
            Err(error) => {
                failed_frames += 1;
                errors.push(format!("datagram {}: {error}", reader.seen_packets()));
            }
        }
    }

    if let Some(store) = store.as_mut() {
        store
            .set_session_meta(
                dispatcher.state().server_id,
                &dispatcher.state().character_name,
                &dispatcher.state().location_id,
            )
            .context("persist session meta")?;
        eprintln!(
            "observations={observations} records_stored={records_stored} orders_total={} histories_total={} gold_total={}",
            store.order_count(),
            store.history_count(),
            store.gold_count()
        );
    }

    let datagram_count = decoded_frames + failed_frames;

    if let Some(expected_path) = check {
        return check_golden(expected_path, &lines);
    }

    if canonical {
        for line in &lines {
            println!("{line}");
        }
        return Ok(());
    }

    for line in &lines {
        println!("{line}");
    }
    println!(
        "file={} datagrams={} payload_bytes={} decoded_frames={} failed_frames={} encrypted_frames={}",
        pcap.display(),
        datagram_count,
        payload_bytes,
        decoded_frames,
        failed_frames,
        encrypted_frames
    );

    if let Some(json_path) = json {
        let record = DumpPacketJson {
            file: pcap.display().to_string(),
            datagrams: datagram_count,
            payload_bytes,
            decoded_frames,
            failed_frames,
            encrypted_frames,
            messages,
            errors,
        };
        let text = serde_json::to_string_pretty(&record).context("encode packet dump")?;
        std::fs::write(json_path, text)
            .with_context(|| format!("write {}", json_path.display()))?;
    }
    Ok(())
}

/// Resolve the item id and enchantment to query from `--item` and `--enchant`.
///
/// `--item` may be a bare id (`T6_X`) or already carry the `@N` suffix capture
/// stores (`T6_X@3`); `--enchant` fills or overrides the suffix. The returned
/// level is `None` only when the id was bare and no `--enchant` was given, in
/// which case every enchantment of the item is shown.
fn resolve_item_query(item: &str, enchant: Option<i64>) -> (String, Option<i64>) {
    let (base, inline) = albion_rust_market::split_enchanted_id(item.trim());
    let level = enchant.or(inline);
    (base.to_string(), level)
}

fn run_orders(
    item: &str,
    enchant: Option<i64>,
    location: Option<&str>,
    db: Option<&Path>,
    json: bool,
) -> anyhow::Result<()> {
    let path = match db {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let store = albion_rust_store::Store::open(&path)
        .with_context(|| format!("open observations db {}", path.display()))?;
    let (base, level) = resolve_item_query(item, enchant);
    let query_item = albion_rust_market::enchanted_id(&base, level.unwrap_or(0));
    let orders: Vec<_> = store
        .latest_orders(&query_item, location)
        .context("query local market orders")?
        .into_iter()
        .filter(|order| level.is_none_or(|level| order.enchantment_level == level))
        .collect();

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&orders).context("encode orders")?
        );
        return Ok(());
    }

    if orders.is_empty() {
        println!("no local orders for item={query_item}");
        return Ok(());
    }

    println!(
        "{:<8} {:<14} {:>3} {:>3} {:>10} {:>6} {:<8} {:>8} OBSERVED_AT",
        "LOCATION", "ITEM", "QL", "EN", "PRICE", "AMOUNT", "TYPE", "AGE"
    );
    let now = albion_rust_core::clock::unix_millis(std::time::SystemTime::now());
    for order in &orders {
        println!(
            "{:<8} {:<14} {:>3} {:>3} {:>10} {:>6} {:<8} {:>8} {}",
            order.location_id,
            order.item_type_id,
            order.quality_level,
            order.enchantment_level,
            order.unit_price_silver,
            order.amount,
            order.auction_type,
            albion_rust_market::freshness(Some(order.last_seen_at), now).label,
            order.observed_at,
        );
    }
    Ok(())
}

fn run_histories(item: i64, db: Option<&Path>, json: bool) -> anyhow::Result<()> {
    let path = match db {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let store = albion_rust_store::Store::open(&path)
        .with_context(|| format!("open observations db {}", path.display()))?;
    let histories = store
        .histories_for(item)
        .context("query local market histories")?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&histories).context("encode histories")?
        );
        return Ok(());
    }

    if histories.is_empty() {
        println!("no local histories for item={item}");
        return Ok(());
    }

    println!(
        "{:>10} {:<10} {:>3} {:>3} {:>12} {:>10} TIMESTAMP",
        "ALBION_ID", "LOCATION", "QL", "TS", "ITEM_AMT", "SILVER"
    );
    for history in &histories {
        println!(
            "{:>10} {:<10} {:>3} {:>3} {:>12} {:>10} {}",
            history.albion_id,
            history.location_id,
            history.quality_level,
            history.timescale,
            history.item_amount,
            history.silver_amount,
            history.timestamp,
        );
    }
    Ok(())
}

fn run_gold(db: Option<&Path>, json: bool) -> anyhow::Result<()> {
    let path = match db {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let store = albion_rust_store::Store::open(&path)
        .with_context(|| format!("open observations db {}", path.display()))?;
    let prices = store.gold_prices().context("query local gold prices")?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&prices).context("encode gold prices")?
        );
        return Ok(());
    }

    if prices.is_empty() {
        println!("no local gold prices");
        return Ok(());
    }

    println!("{:>10} TIMESTAMP", "PRICE");
    for point in &prices {
        println!("{:>10} {}", point.price, point.timestamp);
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct StatusSession {
    server: String,
    character: Option<String>,
    location: Option<String>,
    valid_location: bool,
}

#[derive(serde::Serialize)]
struct StatusStore {
    path: String,
    schema_version: i64,
    orders: i64,
    histories: i64,
    gold: i64,
    size_bytes: Option<u64>,
}

#[derive(serde::Serialize)]
struct StatusReport {
    session: StatusSession,
    store: StatusStore,
    upload: albion_rust_upload::QueueDiagnostics,
}

fn run_status(config: &Config, db: Option<&Path>, json: bool) -> anyhow::Result<()> {
    let path = match db {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let store = albion_rust_store::Store::open(&path)
        .with_context(|| format!("open observations db {}", path.display()))?;
    let queue = albion_rust_upload::Queue::open(&path)
        .with_context(|| format!("open upload queue {}", path.display()))?;

    let server = store
        .get_meta("last_server")
        .context("read last_server")?
        .unwrap_or_else(|| config.server.key().to_string());
    let character = store
        .get_meta("last_character")
        .context("read last_character")?;
    let location = store
        .get_meta("last_location")
        .context("read last_location")?;
    let valid_location = location
        .as_deref()
        .is_some_and(albion_rust_albion::is_known_market_location);
    let size_bytes = std::fs::metadata(&path).ok().map(|meta| meta.len());

    let report = StatusReport {
        session: StatusSession {
            server,
            character,
            location: location.as_deref().map(albion_rust_market::city_or_raw),
            valid_location,
        },
        store: StatusStore {
            path: path.display().to_string(),
            schema_version: store.schema_version(),
            orders: store.order_count(),
            histories: store.history_count(),
            gold: store.gold_count(),
            size_bytes,
        },
        upload: queue.diagnostics().context("compute upload queue stats")?,
    };

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).context("encode status")?
        );
        return Ok(());
    }

    println!(
        "session: server={} character={} location={} valid_location={}",
        report.session.server,
        report.session.character.as_deref().unwrap_or("-"),
        report.session.location.as_deref().unwrap_or("-"),
        report.session.valid_location
    );
    println!(
        "store: path={} schema={} orders={} histories={} gold={} size_bytes={}",
        report.store.path,
        report.store.schema_version,
        report.store.orders,
        report.store.histories,
        report.store.gold,
        report
            .store
            .size_bytes
            .map_or_else(|| "-".to_string(), |bytes| bytes.to_string())
    );
    println!(
        "upload: pending={} inflight={} done={} failed={} oldest_due={} last_error={}",
        report.upload.pending,
        report.upload.inflight,
        report.upload.done,
        report.upload.failed,
        report
            .upload
            .oldest_due
            .map_or_else(|| "-".to_string(), |value| value.to_string()),
        report.upload.last_error.as_deref().unwrap_or("-")
    );
    Ok(())
}

struct BestOptions {
    item: String,
    quality: i64,
    enchant: i64,
    server: Option<String>,
    cities: Option<String>,
    source: String,
    premium: bool,
    endpoint: Option<String>,
    max_age: u64,
    max_local_age: u64,
    no_cache: bool,
    timeout: u64,
    db: Option<PathBuf>,
    json: bool,
}

fn run_best(config: &Config, opts: BestOptions) -> anyhow::Result<()> {
    let server_id = match opts.server.as_deref() {
        Some(raw) => ServerId::parse_key(raw).with_context(|| format!("unknown server {raw:?}"))?,
        None => config.server,
    };
    let source = match opts.source.as_str() {
        "auto" => PriceSource::Auto,
        "aodp" => PriceSource::Aodp,
        "local" => PriceSource::Local,
        other => anyhow::bail!("unknown --source {other:?} (use auto|aodp|local)"),
    };
    let cities: Vec<String> = match opts.cities.as_deref() {
        Some(raw) => raw
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(str::to_string)
            .collect(),
        None => DEFAULT_CITIES
            .iter()
            .map(|city| (*city).to_string())
            .collect(),
    };

    let db_path = match opts.db.as_deref() {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let now = albion_rust_core::clock::unix_millis(std::time::SystemTime::now());
    let tax = if opts.premium {
        TaxConfig::premium()
    } else {
        TaxConfig::free_to_play()
    };

    let query = BoardQuery {
        server: server_id,
        item_type_id: opts.item.clone(),
        quality_level: opts.quality,
        enchantment_level: opts.enchant,
        cities,
        source,
        endpoint: opts.endpoint.clone(),
        max_age: Duration::from_secs(opts.max_age),
        max_local_age: Duration::from_secs(opts.max_local_age),
        no_cache: opts.no_cache,
        timeout: Duration::from_secs(opts.timeout.max(1)),
    };
    let built = build_board(&db_path, &query, now).context("build price board")?;
    let board = built.board;
    let warning = built.warning;

    if let Some(note) = warning.as_deref() {
        eprintln!("warning: {note}");
    }

    if opts.json {
        let rec = analyze(&board, tax);
        let city_point = |city: &albion_rust_market::CityPrice| serde_json::json!({ "city": city.city, "price": city.price, "at": city.at });
        let payload = serde_json::json!({
            "item_type_id": board.item_type_id,
            "quality_level": board.quality_level,
            "enchantment_level": board.enchantment_level,
            "server": server_id.key(),
            "source": board.source.as_str(),
            "generated_at": board.generated_at,
            "aodp_warning": warning,
            "buy_order": rec.buy_order.as_ref().map(city_point),
            "buy_order_suggested": rec.buy_order_suggested,
            "instant_buy": rec.instant_buy.as_ref().map(city_point),
            "sell": rec.sell.as_ref().map(city_point),
            "spread": rec.spread,
            "flip": rec.flip.as_ref().map(|flip| serde_json::json!({
                "buy_city": flip.buy_city,
                "buy_price": flip.buy_price,
                "sell_city": flip.sell_city,
                "sell_price": flip.sell_price,
                "gross": flip.gross,
                "fees": flip.fees,
                "net": flip.net,
                "margin_pct": flip.margin_pct,
            })),
            "cities": board.quotes.iter().map(|entry| serde_json::json!({
                "city": entry.city,
                "sell": entry.quote.cheapest_ask,
                "sell_at": entry.quote.cheapest_ask_at,
                "buy": entry.quote.best_bid,
                "buy_at": entry.quote.best_bid_at,
            })).collect::<Vec<_>>(),
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).context("encode best json")?
        );
        return Ok(());
    }

    print!("{}", format_share(&board, tax, now));
    Ok(())
}

#[derive(serde::Serialize)]
struct UploadJson {
    file: String,
    server: String,
    endpoint: Option<String>,
    dry_run: bool,
    observations: u64,
    enqueued: u64,
    duplicates: u64,
    accepted: u32,
    retried: u32,
    failed: u32,
    skipped: u32,
    queue: albion_rust_upload::QueueStats,
}

#[allow(clippy::too_many_arguments)]
fn run_upload(
    config: &Config,
    pcap: &Path,
    endpoint: Option<&str>,
    server: Option<&str>,
    db: Option<&Path>,
    dry_run: bool,
    count: Option<u64>,
    json: Option<&Path>,
) -> anyhow::Result<()> {
    let server_id = match server {
        Some(raw) => ServerId::parse_key(raw).with_context(|| format!("unknown server {raw:?}"))?,
        None => config.server,
    };
    let db_path = match db {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let queue = albion_rust_upload::Queue::open(&db_path)
        .with_context(|| format!("open upload queue {}", db_path.display()))?;
    let upload_config = albion_rust_upload::UploaderConfig {
        server: server_id,
        base_url: endpoint.map(str::to_string),
        topics: config.upload.topics.clone(),
        enabled: config.upload.enabled || endpoint.is_some(),
        ..albion_rust_upload::UploaderConfig::default()
    };
    let uploader = albion_rust_upload::Uploader::new(queue, upload_config)?;

    let source =
        OfflineSource::new(pcap.to_path_buf()).with_options(OfflineOptions { max_packets: count });
    let mut reader = source.open()?;
    let mut parser = albion_rust_photon::PhotonParser::new();
    let mut dispatcher = albion_rust_albion::Dispatcher::new();
    dispatcher.state_mut().set_server_id(server_id);

    let now = albion_rust_core::clock::unix_millis(std::time::SystemTime::now());
    let mut observations = 0u64;
    let mut enqueued = 0u64;
    let mut duplicates = 0u64;

    while let Some(datagram) = reader.next_datagram()? {
        let Ok(report) = parser.receive_packet(&datagram.payload) else {
            continue;
        };
        for message in report.messages {
            for observation in dispatcher.handle(&message) {
                observations += 1;
                match uploader.enqueue_observation(&observation, now)? {
                    Some(albion_rust_upload::EnqueueOutcome::Enqueued(_)) => enqueued += 1,
                    Some(albion_rust_upload::EnqueueOutcome::Duplicate) => duplicates += 1,
                    None => {}
                }
            }
        }
    }

    let mut summary = albion_rust_upload::RunSummary::default();
    if !dry_run {
        if uploader.is_paused() {
            eprintln!(
                "uploads disabled (upload.enabled = false and no --endpoint); queue left undrained"
            );
        } else {
            let runtime = tokio::runtime::Runtime::new().context("start tokio runtime")?;
            summary = runtime
                .block_on(uploader.run_once())
                .context("drain upload queue")?;
        }
    }

    let store = albion_rust_store::Store::open(&db_path)
        .with_context(|| format!("open observations db {}", db_path.display()))?;
    store
        .set_session_meta(
            dispatcher.state().server_id,
            &dispatcher.state().character_name,
            &dispatcher.state().location_id,
        )
        .context("persist session meta")?;

    let stats = uploader
        .queue()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .stats()?;

    if dry_run {
        println!(
            "dry_run=true server={} observations={observations} enqueued={enqueued} \
             duplicates={duplicates} queue_pending={} queue_done={} queue_failed={}",
            server_id.key(),
            stats.pending,
            stats.done,
            stats.failed
        );
    } else {
        println!(
            "server={} endpoint={} observations={observations} enqueued={enqueued} \
             duplicates={duplicates} accepted={} retried={} failed={} skipped={} \
             queue_pending={} queue_done={} queue_failed={}",
            server_id.key(),
            uploader.base_url(),
            summary.accepted,
            summary.retried,
            summary.failed,
            summary.skipped,
            stats.pending,
            stats.done,
            stats.failed
        );
    }

    if let Some(json_path) = json {
        let record = UploadJson {
            file: pcap.display().to_string(),
            server: server_id.key().to_string(),
            endpoint: endpoint.map(str::to_string),
            dry_run,
            observations,
            enqueued,
            duplicates,
            accepted: summary.accepted,
            retried: summary.retried,
            failed: summary.failed,
            skipped: summary.skipped,
            queue: stats,
        };
        let text = serde_json::to_string_pretty(&record).context("encode upload summary")?;
        std::fs::write(json_path, text)
            .with_context(|| format!("write {}", json_path.display()))?;
    }

    Ok(())
}

#[derive(serde::Serialize)]
struct CloudStatusJson {
    enabled: bool,
    password_set: bool,
    device: String,
    server: i64,
    endpoint: String,
    gate: &'static str,
    push_watermark: i64,
    pull_watermark: i64,
    pull_seq_watermark: i64,
    last_pushed_ack: usize,
    last_pull_returned: usize,
    last_pull_inserted: usize,
    last_pull_updated: usize,
    last_pending: i64,
    last_passes: Vec<albion_rust_cloud::PassRecord>,
    orders: i64,
    histories: i64,
    gold: i64,
}

/// Per-server watermark keys (`cloud_*_watermark:<server>`) with the legacy
/// unsuffixed key read as the fallback seed, matching the sync worker's key
/// scheme (Phase 0.4).
fn read_server_watermarks(store: &albion_rust_store::Store, server: ServerId) -> (i64, i64) {
    let read = |key: String, legacy: &str| -> i64 {
        store
            .get_meta(&key)
            .ok()
            .flatten()
            .or_else(|| store.get_meta(legacy).ok().flatten())
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    };
    let push = read(
        format!("cloud_push_watermark:{}", server.numeric()),
        "cloud_push_watermark",
    );
    let pull = read(
        format!("cloud_pull_watermark:{}", server.numeric()),
        "cloud_pull_watermark",
    );
    (push, pull)
}

/// The seq pull cursor for a server (`cloud_pull_seq_watermark:<server>`).
fn read_seq_watermark(store: &albion_rust_store::Store, server: ServerId) -> i64 {
    store
        .get_meta(&format!("cloud_pull_seq_watermark:{}", server.numeric()))
        .ok()
        .flatten()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

/// This install's stable device id from the store, generating one on first use
/// (the same `meta.cloud_device_id` the sync worker uses).
fn device_id_for(db_path: &Path) -> String {
    use albion_rust_cloud::DEVICE_ID_META_KEY;
    let Ok(store) = albion_rust_store::Store::open(db_path) else {
        return String::new();
    };
    if let Some(id) = store
        .get_meta(DEVICE_ID_META_KEY)
        .ok()
        .flatten()
        .filter(|id| !id.trim().is_empty())
    {
        return id;
    }
    let id = albion_rust_cloud::new_device_id();
    let _ = store.set_meta(DEVICE_ID_META_KEY, &id);
    let _ = store.set_meta(albion_rust_cloud::DEVICE_ID_SEEDED_META_KEY, "1");
    id
}

fn gate_label(state: albion_rust_cloud::GateState) -> &'static str {
    use albion_rust_cloud::GateState;
    match state {
        GateState::Blocked => "blocked",
        GateState::Open => "open",
        GateState::Rejected => "rejected",
    }
}

fn run_cloud(
    config: &Config,
    command: &CloudCommand,
    db: Option<&Path>,
    server: Option<&str>,
    json: bool,
) -> anyhow::Result<()> {
    let db_path = match db {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let server_id = match server {
        Some(raw) => ServerId::parse_key(raw).with_context(|| format!("unknown server {raw:?}"))?,
        None => config.server,
    };
    let gate = albion_rust_cloud::Gate::from_config(&config.cloud);

    match command {
        CloudCommand::Status { last_passes } => {
            let store = albion_rust_store::Store::open(&db_path)
                .with_context(|| format!("open observations db {}", db_path.display()))?;
            let (push_watermark, pull_watermark) = read_server_watermarks(&store, server_id);
            let pull_seq_watermark = read_seq_watermark(&store, server_id);
            let passes = albion_rust_cloud::read_last_passes(&store);
            let last = passes.last();
            let report = CloudStatusJson {
                enabled: config.cloud.enabled,
                password_set: !config.cloud.password.trim().is_empty(),
                device: store
                    .get_meta(albion_rust_cloud::DEVICE_ID_META_KEY)
                    .ok()
                    .flatten()
                    .unwrap_or_default(),
                server: i64::from(server_id.numeric()),
                endpoint: albion_rust_cloud::builtin::SUPABASE_URL.to_string(),
                gate: gate_label(gate.state()),
                push_watermark,
                pull_watermark,
                pull_seq_watermark,
                last_pushed_ack: last.map_or(0, |pass| pass.push_ack),
                last_pull_returned: last.map_or(0, |pass| pass.pull_returned),
                last_pull_inserted: last.map_or(0, |pass| pass.pull_inserted),
                last_pull_updated: last.map_or(0, |pass| pass.pull_updated),
                last_pending: last.map_or(0, |pass| pass.pending),
                last_passes: passes.clone(),
                orders: store.order_count(),
                histories: store.history_count(),
                gold: store.gold_count(),
            };
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).context("encode cloud status")?
                );
                return Ok(());
            }
            println!(
                "cloud: enabled={} password_set={} gate={} endpoint={} device={} server={}",
                report.enabled,
                report.password_set,
                report.gate,
                report.endpoint,
                report.device,
                report.server
            );
            println!(
                "watermarks: push={} pull={} seq={} local: orders={} histories={} gold={}",
                report.push_watermark,
                report.pull_watermark,
                report.pull_seq_watermark,
                report.orders,
                report.histories,
                report.gold
            );
            println!(
                "last pass: pushed_ack={} pull_returned={} pull_inserted={} pull_updated={} pending={}",
                report.last_pushed_ack,
                report.last_pull_returned,
                report.last_pull_inserted,
                report.last_pull_updated,
                report.last_pending
            );
            if *last_passes {
                if passes.is_empty() {
                    println!("last passes: (none recorded)");
                } else {
                    for pass in &passes {
                        println!("last pass: {}", pass.line());
                    }
                }
            }
        }
        CloudCommand::Test => {
            if !gate.is_open() {
                anyhow::bail!(
                    "cloud is blocked: set [cloud] enabled = true and a password in the config"
                );
            }
            let runtime = tokio::runtime::Runtime::new().context("start tokio runtime")?;
            let client = albion_rust_cloud::SupabaseClient::builtin(Duration::from_secs(15))
                .context("build cloud client")?;
            let device = device_id_for(&db_path);
            let result = runtime.block_on(client.pull(
                gate.key(),
                &device,
                server_id,
                i64::MAX - 1,
                i64::MAX - 1,
                1,
            ));
            match result {
                Ok(_) => {
                    if json {
                        println!("{}", serde_json::json!({ "ok": true, "gate": "open" }));
                    } else {
                        println!("cloud gate open (endpoint accepted the password)");
                    }
                }
                Err(error) => {
                    if json {
                        println!(
                            "{}",
                            serde_json::json!({ "ok": false, "gate": "rejected", "error": error.to_string() })
                        );
                    }
                    anyhow::bail!("cloud gate rejected the password: {error}");
                }
            }
        }
        CloudCommand::Sync => {
            if !gate.is_open() {
                anyhow::bail!(
                    "cloud is blocked: set [cloud] enabled = true and a password in the config"
                );
            }
            let mut gate = gate;
            let outcome = albion_rust_cloud::sync_once(
                &db_path,
                server_id,
                &mut gate,
                Duration::from_secs(30),
            )
            .context("sync with the shared cloud")?;
            if outcome.state == albion_rust_cloud::GateState::Rejected {
                anyhow::bail!(
                    "cloud gate rejected the password (wrong password or revoked device)"
                );
            }
            let stats = outcome.stats;
            let pending = albion_rust_store::Store::open(&db_path)
                .ok()
                .and_then(|store| {
                    store
                        .cloud_pending_counts(
                            i64::from(server_id.numeric()),
                            outcome.push_watermark_after,
                        )
                        .ok()
                })
                .unwrap_or_default();
            // Phase 4.6: a CLI sync outside the worker leaves a persisted pass
            // record too, so `cloud status --last-passes` sees it.
            if let Ok(store) = albion_rust_store::Store::open(&db_path) {
                let report = albion_rust_cloud::PassReport {
                    trigger: Some(albion_rust_cloud::Trigger::Manual),
                    server: i64::from(server_id.numeric()),
                    device: store
                        .get_meta(albion_rust_cloud::DEVICE_ID_META_KEY)
                        .ok()
                        .flatten(),
                    push_watermark_after: outcome.push_watermark_after,
                    rows_acknowledged: stats.pushed(),
                    pending: Some(pending),
                    changed: outcome.changed,
                    ..albion_rust_cloud::PassReport::default()
                };
                let _ = albion_rust_cloud::persist_pass_record(
                    &store,
                    &report,
                    &stats,
                    outcome.finished_at,
                );
            }
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "pushed": { "orders": stats.pushed_orders, "histories": stats.pushed_histories, "gold": stats.pushed_gold },
                        "pulled": {
                            "orders": stats.pulled_orders,
                            "histories": stats.pulled_histories,
                            "gold": stats.pulled_gold,
                            "orders_updated": stats.pulled_orders_updated,
                            "histories_updated": stats.pulled_histories_updated,
                            "gold_updated": stats.pulled_gold_updated,
                        },
                        "push_watermark_after": outcome.push_watermark_after,
                        "changed": outcome.changed,
                        "pending": { "orders": pending.orders, "histories": pending.histories, "gold": pending.gold },
                    })
                );
            } else {
                println!(
                    "cloud sync: pushed orders={} histories={} gold={} · pulled orders={} histories={} gold={} (updated o{} h{} g{}) · watermark={} · pending={}",
                    stats.pushed_orders,
                    stats.pushed_histories,
                    stats.pushed_gold,
                    stats.pulled_orders,
                    stats.pulled_histories,
                    stats.pulled_gold,
                    stats.pulled_orders_updated,
                    stats.pulled_histories_updated,
                    stats.pulled_gold_updated,
                    outcome.push_watermark_after,
                    pending.total(),
                );
            }
        }
    }
    Ok(())
}

#[cfg(feature = "ui")]
fn run_ui(config: &Config, db: Option<&Path>, poll_seconds: u64) -> anyhow::Result<()> {
    let path = match db {
        Some(path) => path.to_path_buf(),
        None => paths::default_db_path().context("determine database path")?,
    };
    let config_path = paths::default_config_path();
    albion_rust_ui::run(albion_rust_ui::UiOptions {
        db_path: path,
        poll_interval: Duration::from_secs(poll_seconds.max(1)),
        device: config.capture.device.clone().unwrap_or_default(),
        filter: config.capture.filter.clone(),
        icons: config.ui.icons,
        names: config.ui.names,
        config: config.clone(),
        config_path,
    })
    .map_err(|error| anyhow::anyhow!("desktop view failed: {error}"))
}

/// Seed the decoder with the last persisted session so a capture that lacks a
/// `Join`/cluster change (e.g. a dump appended to a live DB) can still attribute
/// city market orders, which ship `LocationId:null`.
fn seed_dispatcher_from_store(
    dispatcher: &mut albion_rust_albion::Dispatcher,
    store: &albion_rust_store::Store,
) {
    let server = store
        .get_meta("last_server")
        .ok()
        .flatten()
        .and_then(|key| ServerId::parse_key(&key));
    let character = store.get_meta("last_character").ok().flatten();
    let location = store.get_meta("last_location").ok().flatten();
    dispatcher.state_mut().seed(
        server,
        character.as_deref().unwrap_or_default(),
        location.as_deref().unwrap_or_default(),
    );
}

fn check_golden(expected_path: &Path, actual: &[String]) -> anyhow::Result<()> {
    let raw = std::fs::read_to_string(expected_path)
        .with_context(|| format!("read golden {}", expected_path.display()))?;
    let expected: Vec<&str> = raw
        .lines()
        .map(str::trim_end)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect();
    let actual: Vec<&str> = actual.iter().map(|line| line.trim_end()).collect();

    if expected == actual {
        println!(
            "ok: {} lines match {}",
            actual.len(),
            expected_path.display()
        );
        return Ok(());
    }

    if expected.len() != actual.len() {
        eprintln!(
            "golden line count mismatch: expected {} got {} ({})",
            expected.len(),
            actual.len(),
            expected_path.display()
        );
    }
    for (index, (want, got)) in expected.iter().zip(actual.iter()).enumerate() {
        if want != got {
            eprintln!(
                "mismatch at line {}:\n  golden: {want}\n  actual: {got}",
                index + 1
            );
        }
    }
    anyhow::bail!("golden check failed for {}", expected_path.display());
}

fn dump_message_record(message: &albion_rust_photon::PhotonMessage) -> DumpMessageRecord {
    use albion_rust_photon::MessageKind;

    let (operation_kind, operation_code, return_code, debug_message) = match &message.kind {
        MessageKind::Request { operation_code } => ("request", Some(*operation_code), None, None),
        MessageKind::Response {
            operation_code,
            return_code,
            debug_message,
        } => (
            "response",
            Some(*operation_code),
            Some(*return_code),
            Some(debug_message.clone()),
        ),
        MessageKind::Event { code } => ("event", Some(*code), None, None),
        MessageKind::Encrypted => ("encrypted", None, None, None),
    };
    let params = message
        .params
        .iter()
        .map(|(key, value)| DumpParamRecord {
            key: *key,
            value: albion_rust_photon::format_value(value, 0),
        })
        .collect();
    DumpMessageRecord {
        operation_kind,
        operation_code,
        return_code,
        debug_message,
        params,
    }
}

fn self_check() {
    albion_rust_capture::self_check();
    albion_rust_photon::self_check();
    albion_rust_albion::self_check();
    albion_rust_store::self_check();
    albion_rust_upload::self_check();
    albion_rust_aodp::self_check();
    albion_rust_market::self_check();
    #[cfg(feature = "ui")]
    albion_rust_ui::self_check();
    println!("ok");
}

fn load_config(explicit: Option<&Path>) -> anyhow::Result<Config> {
    let path = match explicit {
        Some(p) => Some(p.to_path_buf()),
        None => paths::default_config_path().filter(|p| p.exists()),
    };
    let Some(path) = path else {
        return Ok(Config::default());
    };
    let src = std::fs::read_to_string(&path)
        .with_context(|| format!("read config {}", path.display()))?;
    Config::from_toml(&src).with_context(|| format!("parse config {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_definition_is_valid() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    /// Phase 4.6: `cloud status` reports the device id, the per-server
    /// watermarks, the last pass's ack/pull figures and the persisted pass
    /// list, so a CLI user can verify what the UI shows.
    #[test]
    fn cloud_status_cli_reports_ack_and_pull_figures() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("observations.db");
        let config_path = dir.path().join("config.toml");
        let store = albion_rust_store::Store::open(&db).expect("open");
        store
            .set_meta(albion_rust_cloud::DEVICE_ID_META_KEY, "device-phase4")
            .unwrap();
        let first = albion_rust_cloud::PassRecord {
            trigger: "store-write".to_string(),
            server: i64::from(ServerId::Asia.numeric()),
            device: "device-phase4".to_string(),
            finished_at: 1_000,
            push_selected: 3,
            push_ack: 3,
            push_batches: 1,
            pull_returned: 2,
            pull_inserted: 1,
            pull_updated: 1,
            pending: 0,
            changed: true,
            ..Default::default()
        };
        let second = albion_rust_cloud::PassRecord {
            trigger: "manual".to_string(),
            finished_at: 2_000,
            push_selected: 5,
            push_ack: 4,
            push_batches: 1,
            push_failed: true,
            pull_returned: 3,
            pull_inserted: 0,
            pull_updated: 0,
            pull_own: 2,
            pull_dup: 1,
            pending: 1,
            ..Default::default()
        };
        for record in [first, second] {
            assert!(
                albion_rust_cloud::persist_pass_record(
                    &store,
                    &albion_rust_cloud::PassReport {
                        trigger: Some(albion_rust_cloud::Trigger::Manual),
                        server: record.server,
                        device: Some(record.device.clone()),
                        push_watermark_after: record.push_watermark_after,
                        rows_selected: record.push_selected,
                        rows_acknowledged: record.push_ack,
                        push_batches: record.push_batches,
                        push_partial_ack: record.push_failed,
                        pull_rows_returned: record.pull_returned,
                        pull_rows_own_device: record.pull_own,
                        pull_rows_duplicate: record.pull_dup,
                        pending: Some(albion_rust_store::CloudPending {
                            orders: record.pending,
                            histories: 0,
                            gold: 0,
                        }),
                        changed: record.changed,
                        ..albion_rust_cloud::PassReport::default()
                    },
                    &albion_rust_cloud::SyncStats {
                        selected_orders: record.push_selected,
                        pushed_orders: record.push_ack,
                        pulled_orders: record.pull_inserted,
                        pulled_orders_updated: record.pull_updated,
                        ..albion_rust_cloud::SyncStats::default()
                    },
                    record.finished_at,
                )
                .is_ok()
            );
            let _ = record;
        }
        drop(store);

        std::fs::write(&config_path, "[cloud]\nenabled = false\npassword = \"\"\n").unwrap();
        let config = load_config(Some(&config_path)).unwrap();
        let json = true;
        let command = CloudCommand::Status { last_passes: true };
        // The CLI prints; capture nothing, just assert it succeeds with the
        // record present and absent.
        run_cloud(&config, &command, Some(&db), Some("asia"), json).expect("status json");
        run_cloud(&config, &command, Some(&db), Some("asia"), false).expect("status text");

        // Reading the store directly shows the same figures the CLI printed.
        let store = albion_rust_store::Store::open(&db).unwrap();
        let passes = albion_rust_cloud::read_last_passes(&store);
        assert_eq!(passes.len(), 2, "two persisted passes");
        assert_eq!(
            store
                .get_meta(albion_rust_cloud::DEVICE_ID_META_KEY)
                .unwrap()
                .as_deref(),
            Some("device-phase4")
        );
        let (push, pull) = read_server_watermarks(&store, ServerId::Asia);
        assert_eq!((push, pull), (0, 0), "per-server keys default to 0");
        assert_eq!(
            read_seq_watermark(&store, ServerId::Asia),
            0,
            "seq cursor defaults to 0"
        );
    }
}
