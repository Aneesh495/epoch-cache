use crate::service::ServerResult;
use epoch_cache::*;
use serde::Serialize;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::alloc::System;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Read as _, Write};
use std::path::Path;
use std::time::Instant;

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const TRACE_HEADER: &str = "at,tenant,key,bytes,cost,origin,purge,stale";
const LEDGER_HEADER: &str = "at,tenant,key,class,generation,version,completion,origin_work,served_bytes,latency_ns,allocations,allocated_bytes,charged_bytes";
const MAX_REQUESTS: u64 = 2_000_000;
const MAX_PAYLOAD_BYTES: usize = 65_536;
const MAX_DISTINCT_OBJECTS: usize = 131_072;

#[derive(Clone, Copy)]
enum Availability {
    Up,
    Down,
    Missing,
}

struct Request<'a> {
    at: Tick,
    tenant: &'a str,
    key: &'a str,
    bytes: usize,
    cost: u32,
    origin: Availability,
    purge: bool,
    stale: bool,
}

fn flag(raw: &str) -> ServerResult<bool> {
    match raw {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err("expected flag 0 or 1".into()),
    }
}

impl<'a> Request<'a> {
    fn parse(line: &'a str) -> ServerResult<Self> {
        let fields: Vec<_> = line.trim_end().split(',').collect();
        let [at, tenant, key, bytes, cost, origin, purge, stale] = fields.as_slice() else {
            return Err("expected eight comma-delimited fields".into());
        };
        let request = Self {
            at: at.parse()?,
            tenant,
            key,
            bytes: bytes.parse()?,
            cost: cost.parse()?,
            origin: match *origin {
                "up" => Availability::Up,
                "down" => Availability::Down,
                "missing" => Availability::Missing,
                _ => return Err("unknown origin shape".into()),
            },
            purge: flag(purge)?,
            stale: flag(stale)?,
        };
        if !matches!(request.tenant, "alpha" | "beta")
            || request.key.is_empty()
            || request.key.len() > 32
            || !request
                .key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            || request.bytes > MAX_PAYLOAD_BYTES
            || request.cost == 0
            || (matches!(request.origin, Availability::Missing) && request.bytes != 0)
        {
            return Err("request exceeds replay bounds".into());
        }
        Ok(request)
    }
}

fn class_name(class: Class) -> &'static str {
    match class {
        Class::Fresh => "fresh",
        Class::Negative => "negative",
        Class::Revalidating => "revalidating",
        Class::OutageStale => "outage_stale",
        Class::Loading => "loading",
        Class::Joined => "joined",
        Class::Backoff => "backoff",
        Class::QueueFull => "queue_full",
    }
}

fn completion_name(completion: Completion) -> &'static str {
    match completion {
        Completion::Stored => "stored",
        Completion::DiskOnly => "disk_only",
        Completion::Rejected => "rejected",
        Completion::OriginFailed => "origin_failed",
        Completion::Fenced => "fenced",
        Completion::Expired => "expired",
        Completion::Cancelled => "cancelled",
        Completion::Bypassed => "bypassed",
    }
}

#[derive(Default, Serialize)]
struct Counters {
    requests: u64,
    misses: u64,
    origin_requests: u64,
    origin_work: u64,
    uncached_work: u64,
    served_bytes: u64,
    requested_bytes: u64,
    freshness_violations: u64,
    slo_violations: u64,
    allocations: u64,
    allocated_bytes: u64,
    max_charged_bytes: usize,
    active_ns: u64,
}

struct Observation {
    at: Tick,
    class: Class,
    generation: u64,
    version: u64,
    completion: &'static str,
    origin_work: u64,
    served_bytes: u64,
    latency_ns: u64,
    allocations: u64,
    allocated_bytes: u64,
    charged_bytes: usize,
    freshness_violation: bool,
}

impl Counters {
    fn account(&mut self, request: &Request<'_>, observed: &Observation, slo_ns: u64) {
        self.requests += 1;
        self.misses += u64::from(observed.version == 0);
        self.origin_requests += u64::from(observed.generation != 0);
        self.origin_work += observed.origin_work;
        self.uncached_work += u64::from(request.cost);
        self.served_bytes += observed.served_bytes;
        self.requested_bytes += request.bytes as u64;
        self.freshness_violations += u64::from(observed.freshness_violation);
        self.slo_violations += u64::from(observed.latency_ns > slo_ns);
        self.allocations += observed.allocations;
        self.allocated_bytes += observed.allocated_bytes;
        self.max_charged_bytes = self.max_charged_bytes.max(observed.charged_bytes);
        self.active_ns += observed.latency_ns;
    }
}

#[derive(Serialize)]
struct Report {
    schema: u32,
    name: String,
    policy: Policy,
    bytes_per_tenant: usize,
    slo_ns: u64,
    totals: Counters,
    tenants: BTreeMap<String, Counters>,
    p95_ns: u64,
    p99_ns: u64,
    active_rate_milli: u128,
    origin_work_saved: u64,
    jain_byte_hit: Option<f64>,
}

fn observe(cache: &Cache, request: &Request<'_>, version: Version) -> ServerResult<Observation> {
    let before = Region::new(GLOBAL);
    let start = Instant::now();
    if request.purge {
        cache.purge(request.tenant, request.key, request.at)?;
    }
    let read = cache.begin(
        request.tenant,
        request.key,
        request.at,
        Constraint {
            allow_stale: request.stale,
            ..Default::default()
        },
    )?;
    let (generation, origin_work, completion) = if let Some(lease) = &read.lease {
        let (work, reply) = if matches!(request.origin, Availability::Down) {
            (request.cost, Origin::Failed)
        } else {
            let freshness = Freshness {
                fresh: 500,
                revalidate: 100,
                on_error: 400,
            };
            if lease.conditional() == Some(version) {
                let cost = (request.cost / 8).max(1);
                (
                    cost,
                    Origin::Unchanged {
                        version,
                        freshness,
                        cost,
                    },
                )
            } else {
                let body = match request.origin {
                    Availability::Missing => Body::Missing,
                    Availability::Up => Body::Value(vec![0x65; request.bytes].into()),
                    Availability::Down => unreachable!(),
                };
                (
                    request.cost,
                    Origin::Value {
                        body,
                        version,
                        freshness,
                        cost: request.cost,
                    },
                )
            }
        };
        (
            lease.id(),
            u64::from(work),
            completion_name(cache.complete(lease, request.at, reply)?),
        )
    } else {
        (0, 0, "none")
    };
    let stats = cache.stats(request.tenant)?;
    let latency_ns = (start.elapsed().as_nanos() as u64).max(1);
    let change = before.change();
    let object = read.object.as_ref();
    let freshness_violation = object.is_some_and(|entry| {
        entry.version != version
            || match read.class {
                Class::Fresh | Class::Negative => request.at >= entry.fresh_until,
                Class::Revalidating => !request.stale || request.at >= entry.revalidate_until,
                Class::OutageStale => !request.stale || request.at >= entry.error_until,
                _ => true,
            }
    });
    Ok(Observation {
        at: request.at,
        class: read.class,
        generation,
        version: object.map_or(0, |entry| entry.version.revision),
        completion,
        origin_work,
        served_bytes: object.map_or(0, |entry| entry.body.len() as u64),
        latency_ns,
        allocations: change.allocations as u64 + change.reallocations as u64,
        allocated_bytes: change.bytes_allocated as u64 + change.bytes_reallocated.max(0) as u64,
        charged_bytes: stats.charged_bytes,
        freshness_violation,
    })
}

fn next_line(reader: &mut impl BufRead, line: &mut String) -> ServerResult<bool> {
    line.clear();
    let read = reader.take(257).read_line(line)?;
    if read == 257 || (read > 0 && !line.ends_with('\n')) {
        return Err("unterminated or oversized trace row".into());
    }
    Ok(read != 0)
}

pub fn run(
    input: &Path,
    output: &Path,
    name: String,
    policy: Policy,
    budget: usize,
    slo_ns: u64,
) -> ServerResult<()> {
    if !(256..=16 * 1024 * 1024).contains(&budget) || slo_ns == 0 {
        return Err("invalid replay budget or latency SLO".into());
    }
    let mut config = Config {
        policy,
        max_payload_bytes: MAX_PAYLOAD_BYTES,
        audit_capacity: 0,
        ..Default::default()
    };
    for tenant in config.tenants.values_mut() {
        tenant.ram_bytes = budget;
    }
    let cache = Cache::new(config)?;
    let mut reader = BufReader::new(
        File::open(input)
            .map_err(|error| format!("cannot read trace {}: {error}", input.display()))?,
    );
    let mut line = String::new();
    if !next_line(&mut reader, &mut line)? || line.trim_end() != TRACE_HEADER {
        return Err("unknown trace schema".into());
    }
    fs::create_dir(output)?;
    let mut ledger = BufWriter::new(File::create(output.join("ledger.csv"))?);
    writeln!(ledger, "{LEDGER_HEADER}")?;
    let mut totals = Counters::default();
    let mut tenants: BTreeMap<String, Counters> = ["alpha", "beta"]
        .map(|name| (name.into(), Counters::default()))
        .into();
    let mut versions: BTreeMap<(String, String), (Version, usize, bool)> = BTreeMap::new();
    let mut timings = Vec::new();
    let mut last = 0;

    while next_line(&mut reader, &mut line)? {
        if totals.requests == MAX_REQUESTS {
            return Err("trace request limit exceeded".into());
        }
        let request = Request::parse(&line)?;
        if request.at < last {
            return Err("trace clock regressed".into());
        }
        last = request.at;
        let key = (request.tenant.to_owned(), request.key.to_owned());
        let missing = matches!(request.origin, Availability::Missing);
        let new_version = Version {
            epoch: 1,
            revision: totals.requests + 1,
        };
        let identity = versions
            .entry(key)
            .or_insert((new_version, request.bytes, missing));
        if request.purge {
            *identity = (new_version, request.bytes, missing);
        } else if !matches!(request.origin, Availability::Down)
            && (identity.1 != request.bytes || identity.2 != missing)
        {
            return Err("body identity changes require a purge".into());
        }
        let version = identity.0;
        if versions.len() > MAX_DISTINCT_OBJECTS {
            return Err("too many distinct trace objects".into());
        }
        let observed = observe(&cache, &request, version)?;
        totals.account(&request, &observed, slo_ns);
        tenants
            .get_mut(request.tenant)
            .expect("validated tenant")
            .account(&request, &observed, slo_ns);
        timings.push(observed.latency_ns);
        writeln!(
            ledger,
            "{},{},{},{},{},{},{},{},{},{},{},{},{}",
            observed.at,
            request.tenant,
            request.key,
            class_name(observed.class),
            observed.generation,
            observed.version,
            observed.completion,
            observed.origin_work,
            observed.served_bytes,
            observed.latency_ns,
            observed.allocations,
            observed.allocated_bytes,
            observed.charged_bytes,
        )?;
    }
    if timings.is_empty() {
        return Err("replay needs at least one request".into());
    }
    ledger.flush()?;
    timings.sort_unstable();
    let percentile = |percent: usize| timings[(timings.len() * percent).div_ceil(100_usize) - 1];
    let hits: Vec<_> = tenants
        .values()
        .filter(|row| row.requested_bytes > 0)
        .map(|row| row.served_bytes as f64 / row.requested_bytes as f64)
        .collect();
    let squares: f64 = hits.iter().map(|value| value * value).sum();
    let jain_byte_hit =
        (squares > 0.0).then(|| hits.iter().sum::<f64>().powi(2) / (hits.len() as f64 * squares));
    let report = Report {
        schema: 1,
        name,
        policy,
        bytes_per_tenant: budget,
        slo_ns,
        p95_ns: percentile(95_usize),
        p99_ns: percentile(99_usize),
        jain_byte_hit,
        origin_work_saved: totals.uncached_work.saturating_sub(totals.origin_work),
        active_rate_milli: u128::from(totals.requests) * 1_000_000_000_000
            / u128::from(totals.active_ns),
        totals,
        tenants,
    };
    let mut json = BufWriter::new(File::create(output.join("report.json"))?);
    serde_json::to_writer_pretty(&mut json, &report)?;
    writeln!(json)?;
    json.flush()?;
    Ok(())
}
