use crate::disk::Disk;
use crate::policy::{Memory, shard_index};
use crate::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::RandomState;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, RwLock};

static CACHE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditKind {
    Start,
    Stored,
    Rejected,
    Failed,
    Fenced,
    Expired,
    OriginTimeout,
    Cancelled,
    Bypassed,
    Purge,
    PurgeTenant,
    Reload,
    DiskOnly,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Audit {
    pub at: Tick,
    pub kind: AuditKind,
    pub generation: u64,
    pub key: Option<Box<str>>,
    pub version: Option<Version>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Stats {
    pub requests: u64,
    pub fresh: u64,
    pub negative: u64,
    pub revalidating: u64,
    pub outage_stale: u64,
    pub loading: u64,
    pub joined: u64,
    pub backoff: u64,
    pub queue_full: u64,
    pub starts: u64,
    pub coalesced: u64,
    pub stored: u64,
    pub disk_only: u64,
    pub admission_rejected: u64,
    pub failures: u64,
    pub fenced: u64,
    pub expired: u64,
    #[serde(default)]
    pub origin_timeouts: u64,
    pub cancelled: u64,
    pub bypassed: u64,
    pub purges: u64,
    pub evicted: u64,
    pub collected: u64,
    pub disk_hits: u64,
    pub in_flight: usize,
    pub peak_in_flight: usize,
    pub resident: usize,
    pub charged_bytes: usize,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Purge {
    pub generation: u64,
    pub removed: usize,
    pub retired_leases: usize,
    pub disk_removed: usize,
}

struct Flight {
    id: u64,
    deadline: Tick,
    predecessor: Option<Object>,
    origin_started: bool,
}

struct TenantState {
    clock: Tick,
    sequence: u64,
    memory: Memory,
    flights: HashMap<Box<str>, Flight>,
    retry: HashMap<Box<str>, Tick>,
    next_expiry: Tick,
    audit: VecDeque<Audit>,
    stats: Stats,
}

impl TenantState {
    fn new(config: &Config, limits: &Tenant) -> Self {
        Self {
            clock: 0,
            sequence: 0,
            memory: Memory::new(config.policy, limits.ram_bytes, config.window_percent),
            flights: HashMap::new(),
            retry: HashMap::new(),
            next_expiry: Tick::MAX,
            audit: VecDeque::new(),
            stats: Stats::default(),
        }
    }

    fn check_time(&mut self, now: Tick) -> Result<()> {
        if now < self.clock {
            return Err(Error::Clock);
        }
        self.clock = now;
        Ok(())
    }

    fn next(&mut self) -> Result<u64> {
        self.sequence = self.sequence.checked_add(1).ok_or(Error::Overflow)?;
        Ok(self.sequence)
    }

    fn log(&mut self, capacity: usize, event: Audit) {
        if capacity > 0 {
            while self.audit.len() >= capacity {
                self.audit.pop_front();
            }
            self.audit.push_back(event);
        }
    }

    fn expire(&mut self, now: Tick, config: &Config, limits: &Tenant) {
        if now < self.next_expiry {
            return;
        }
        let mut next_expiry = Tick::MAX;
        let mut expired = Vec::new();
        self.flights.retain(|key, flight| {
            if flight.deadline <= now {
                expired.push((
                    flight.id,
                    key.clone(),
                    flight.deadline,
                    flight.origin_started,
                ));
                false
            } else {
                next_expiry = next_expiry.min(flight.deadline);
                true
            }
        });
        expired.sort_unstable();
        for (generation, key, deadline, started) in expired {
            increment(&mut self.stats.expired);
            let kind = if started {
                self.origin_deadline(&key, now, deadline, config, limits);
                AuditKind::OriginTimeout
            } else {
                AuditKind::Expired
            };
            self.log(
                config.audit_capacity,
                Audit {
                    at: now,
                    kind,
                    generation,
                    key: Some(key),
                    version: None,
                },
            );
        }
        self.next_expiry = next_expiry;
    }

    fn origin_deadline(
        &mut self,
        key: &str,
        now: Tick,
        deadline: Tick,
        config: &Config,
        limits: &Tenant,
    ) {
        increment(&mut self.stats.origin_timeouts);
        self.retry_at(
            key,
            now,
            limits.queue_limit * 2,
            deadline.saturating_add(config.retry_ms),
        );
    }

    fn retry_at(&mut self, key: &str, now: Tick, limit: usize, until: Tick) {
        if until <= now {
            return;
        }
        self.retry.retain(|_, at| *at > now);
        if self.retry.len() == limit && !self.retry.contains_key(key) {
            if let Some((oldest, _)) = self
                .retry
                .iter()
                .min_by(|(a, a_at), (b, b_at)| a_at.cmp(b_at).then_with(|| a.cmp(b)))
            {
                let oldest = oldest.clone();
                self.retry.remove(&oldest);
            }
        }
        self.retry.insert(key.into(), until);
    }

    fn stats(&self) -> Stats {
        let mut stats = self.stats.clone();
        stats.in_flight = self.flights.len();
        stats.resident = self.memory.len();
        stats.charged_bytes = self.memory.used();
        stats
    }
}

fn increment(counter: &mut u64) {
    *counter = counter.saturating_add(1);
}

fn add(counter: &mut u64, amount: u64) {
    *counter = counter.saturating_add(amount);
}

/// The caller supplies time and performs origin work outside the cache locks.
/// A lease is valid only in its issuing cache, tenant and key.
pub struct Cache {
    id: u64,
    config: RwLock<Config>,
    placement: RandomState,
    shards: Vec<Mutex<BTreeMap<String, TenantState>>>,
    disk: Option<Mutex<Disk>>,
}

impl Cache {
    pub fn new(config: Config) -> Result<Self> {
        config.validate()?;
        if config.tenants.values().any(|tenant| tenant.disk_bytes != 0) {
            return Err(Error::Config("disk quota requires an opened disk tier"));
        }
        Self::initialize(config, None)
    }

    pub fn open(config: Config, path: &Path, now: Tick) -> Result<Self> {
        config.validate()?;
        let disk = Disk::open(path, &config, now)?;
        Self::initialize(config, Some(disk))
    }

    fn initialize(config: Config, disk: Option<Disk>) -> Result<Self> {
        let id = CACHE_ID
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| Error::Overflow)?;
        let placement = RandomState::new();
        let mut shards = vec![];
        let mut maps: Vec<BTreeMap<_, _>> = (0..config.shards).map(|_| BTreeMap::new()).collect();
        for (name, limits) in &config.tenants {
            let index = shard_index(&placement, name, config.shards);
            maps[index].insert(name.clone(), TenantState::new(&config, limits));
        }
        shards.extend(maps.into_iter().map(Mutex::new));
        Ok(Self {
            id,
            config: RwLock::new(config),
            placement,
            shards,
            disk: disk.map(Mutex::new),
        })
    }

    fn shard(&self, tenant: &str) -> Result<MutexGuard<'_, BTreeMap<String, TenantState>>> {
        self.shards[shard_index(&self.placement, tenant, self.shards.len())]
            .lock()
            .map_err(|_| Error::Lock)
    }

    pub fn config(&self) -> Result<Config> {
        self.config
            .read()
            .map(|config| config.clone())
            .map_err(|_| Error::Lock)
    }

    pub fn begin(
        &self,
        tenant: &str,
        key: &str,
        now: Tick,
        constraint: Constraint,
    ) -> Result<Read> {
        let config = self.config.read().map_err(|_| Error::Lock)?;
        let limits = config.tenants.get(tenant).ok_or(Error::Tenant)?;
        check_key(key, config.max_key_bytes)?;
        let mut map = self.shard(tenant)?;
        let state = map.get_mut(tenant).ok_or(Error::Tenant)?;
        state.check_time(now)?;
        let tick = state.next()?;
        state.expire(now, &config, limits);
        state.memory.observe(key);

        let mut source = Tier::Ram;
        let mut object = state.memory.get(key).cloned();
        if object.is_none() && limits.disk_bytes != 0 {
            object = self.disk_lock()?.get(tenant, key, now)?;
            if let Some(cached) = &object {
                source = Tier::Disk;
                if cached.fresh_until > now {
                    let admission = state.memory.insert(key, cached.clone(), tick);
                    add(&mut state.stats.evicted, admission.evictions);
                }
            }
        }
        let eligible = object
            .as_ref()
            .filter(|entry| entry.version >= constraint.min_version);
        let backoff = state.retry.get(key).is_some_and(|at| *at > now);
        let joined = state.flights.contains_key(key);
        let mut lease = None;
        let mut output = None;

        let class = if let Some(fresh) = eligible.filter(|entry| now < entry.fresh_until) {
            output = Some(fresh.clone());
            if matches!(fresh.body, Body::Missing) {
                Class::Negative
            } else {
                Class::Fresh
            }
        } else {
            let stale = eligible
                .filter(|entry| constraint.allow_stale && matches!(entry.body, Body::Value(_)));
            let refresh = if backoff {
                Class::Backoff
            } else if joined {
                increment(&mut state.stats.coalesced);
                Class::Joined
            } else if state.flights.len() == limits.queue_limit {
                Class::QueueFull
            } else {
                let deadline = now.checked_add(config.lease_ms).ok_or(Error::Overflow)?;
                let conditional = object.as_ref().map(|entry| entry.version);
                state.flights.insert(
                    key.into(),
                    Flight {
                        id: tick,
                        deadline,
                        predecessor: object.clone(),
                        origin_started: false,
                    },
                );
                state.next_expiry = state.next_expiry.min(deadline);
                state.stats.peak_in_flight = state.stats.peak_in_flight.max(state.flights.len());
                increment(&mut state.stats.starts);
                state.log(
                    config.audit_capacity,
                    Audit {
                        at: now,
                        kind: AuditKind::Start,
                        generation: tick,
                        key: Some(key.into()),
                        version: conditional,
                    },
                );
                lease = Some(Lease {
                    cache: self.id,
                    id: tick,
                    tenant: tenant.into(),
                    key: key.into(),
                    deadline,
                    conditional,
                });
                Class::Loading
            };
            if let Some(entry) = stale.filter(|entry| backoff && now < entry.error_until) {
                output = Some(entry.clone());
                Class::OutageStale
            } else if let Some(entry) =
                stale.filter(|entry| !backoff && now < entry.revalidate_until)
            {
                output = Some(entry.clone());
                Class::Revalidating
            } else {
                refresh
            }
        };

        increment(&mut state.stats.requests);
        increment(match class {
            Class::Fresh => &mut state.stats.fresh,
            Class::Negative => &mut state.stats.negative,
            Class::Revalidating => &mut state.stats.revalidating,
            Class::OutageStale => &mut state.stats.outage_stale,
            Class::Loading => &mut state.stats.loading,
            Class::Joined => &mut state.stats.joined,
            Class::Backoff => &mut state.stats.backoff,
            Class::QueueFull => &mut state.stats.queue_full,
        });
        let tier = output.as_ref().map(|_| source);
        if tier == Some(Tier::Disk) {
            increment(&mut state.stats.disk_hits);
        }
        if tier.is_some() {
            state.memory.touch(key, tick);
        }
        Ok(Read {
            class,
            object: output,
            tier,
            lease,
        })
    }

    /// Claims physical origin work for this lease. Call just before issuing the
    /// request. After a claimed lease times out, subsequent reads observe
    /// bounded failure backoff. A lease that only waited in a queue expires
    /// without changing the key's origin status.
    pub fn start_origin(&self, lease: &Lease, now: Tick) -> Result<bool> {
        if lease.cache != self.id {
            return Ok(false);
        }
        let config = self.config.read().map_err(|_| Error::Lock)?;
        let limits = config.tenants.get(lease.tenant()).ok_or(Error::Tenant)?;
        let mut map = self.shard(lease.tenant())?;
        let state = map.get_mut(lease.tenant()).ok_or(Error::Tenant)?;
        state.check_time(now)?;
        state.expire(now, &config, limits);
        let Some(flight) = state.flights.get_mut(lease.key()) else {
            return Ok(false);
        };
        if flight.id != lease.id || flight.origin_started {
            return Ok(false);
        }
        flight.origin_started = true;
        Ok(true)
    }

    pub fn complete(&self, lease: &Lease, now: Tick, origin: Origin) -> Result<Completion> {
        self.finish(lease, now, Some(origin))
    }

    pub fn cancel(&self, lease: &Lease, now: Tick) -> Result<Completion> {
        self.finish(lease, now, None)
    }

    fn finish(&self, lease: &Lease, now: Tick, origin: Option<Origin>) -> Result<Completion> {
        if lease.cache != self.id {
            return Ok(Completion::Fenced);
        }
        let config = self.config.read().map_err(|_| Error::Lock)?;
        let limits = config.tenants.get(lease.tenant()).ok_or(Error::Tenant)?;
        let mut map = self.shard(lease.tenant())?;
        let state = map.get_mut(lease.tenant()).ok_or(Error::Tenant)?;
        state.check_time(now)?;
        let mut version = None;
        let flight = state
            .flights
            .get(lease.key())
            .filter(|flight| flight.id == lease.id);
        let mut timed_out = false;
        let completion = match (flight, origin) {
            (None, _) => Completion::Fenced,
            (Some(flight), _) if now >= flight.deadline => {
                let deadline = flight.deadline;
                timed_out = flight.origin_started;
                state.flights.remove(lease.key());
                if timed_out {
                    state.origin_deadline(lease.key(), now, deadline, &config, limits);
                }
                Completion::Expired
            }
            (Some(_), None) => {
                state.flights.remove(lease.key());
                Completion::Cancelled
            }
            (Some(_), Some(Origin::Failed)) => {
                state.flights.remove(lease.key());
                state.retry_at(
                    lease.key(),
                    now,
                    limits.queue_limit * 2,
                    now.saturating_add(config.retry_ms),
                );
                Completion::OriginFailed
            }
            (Some(_), Some(Origin::Bypass)) => {
                if limits.disk_bytes != 0 {
                    self.disk_lock()?
                        .purge(lease.tenant(), Some(lease.key()), now)?;
                }
                state.memory.remove(lease.key());
                state.flights.remove(lease.key());
                state.retry.remove(lease.key());
                Completion::Bypassed
            }
            (Some(flight), Some(reply)) => {
                let object = validated_object(&config, now, flight.predecessor.as_ref(), reply)?;
                version = Some(object.version);
                let tick = state.next()?;
                let reusable = object.fresh_until > now;
                let disk_stored = if limits.disk_bytes != 0 {
                    self.disk_lock()?.replace(
                        lease.tenant(),
                        lease.key(),
                        now,
                        reusable.then_some(&object),
                        limits.disk_bytes,
                    )?
                } else {
                    false
                };
                let admission = if reusable {
                    state.memory.insert(lease.key(), object, tick)
                } else {
                    state.memory.remove(lease.key());
                    Default::default()
                };
                add(&mut state.stats.evicted, admission.evictions);
                state.flights.remove(lease.key());
                state.retry.remove(lease.key());
                if admission.stored {
                    Completion::Stored
                } else if disk_stored {
                    Completion::DiskOnly
                } else {
                    Completion::Rejected
                }
            }
        };

        let (counter, kind) = match completion {
            Completion::Stored => (&mut state.stats.stored, AuditKind::Stored),
            Completion::DiskOnly => (&mut state.stats.disk_only, AuditKind::DiskOnly),
            Completion::Rejected => (&mut state.stats.admission_rejected, AuditKind::Rejected),
            Completion::OriginFailed => (&mut state.stats.failures, AuditKind::Failed),
            Completion::Fenced => (&mut state.stats.fenced, AuditKind::Fenced),
            Completion::Expired if timed_out => {
                (&mut state.stats.expired, AuditKind::OriginTimeout)
            }
            Completion::Expired => (&mut state.stats.expired, AuditKind::Expired),
            Completion::Cancelled => (&mut state.stats.cancelled, AuditKind::Cancelled),
            Completion::Bypassed => (&mut state.stats.bypassed, AuditKind::Bypassed),
        };
        increment(counter);
        state.log(
            config.audit_capacity,
            Audit {
                at: now,
                kind,
                generation: lease.id,
                key: Some(lease.key.clone()),
                version,
            },
        );
        Ok(completion)
    }

    pub fn purge(&self, tenant: &str, key: &str, now: Tick) -> Result<Purge> {
        self.invalidate(tenant, Some(key), now)
    }

    pub fn purge_tenant(&self, tenant: &str, now: Tick) -> Result<Purge> {
        self.invalidate(tenant, None, now)
    }

    fn invalidate(&self, tenant: &str, key: Option<&str>, now: Tick) -> Result<Purge> {
        let config = self.config.read().map_err(|_| Error::Lock)?;
        let limits = config.tenants.get(tenant).ok_or(Error::Tenant)?;
        if let Some(key) = key {
            check_key(key, config.max_key_bytes)?;
        }
        let mut map = self.shard(tenant)?;
        let state = map.get_mut(tenant).ok_or(Error::Tenant)?;
        state.check_time(now)?;
        let generation = state.next()?;
        let disk_removed = if limits.disk_bytes != 0 {
            self.disk_lock()?.purge(tenant, key, now)?
        } else {
            0
        };
        let (removed, retired_leases, kind) = if let Some(key) = key {
            state.retry.remove(key);
            (
                usize::from(state.memory.remove(key).is_some()),
                usize::from(state.flights.remove(key).is_some()),
                AuditKind::Purge,
            )
        } else {
            let removed = state.memory.len();
            let retired = state.flights.len();
            state.memory = Memory::new(config.policy, limits.ram_bytes, config.window_percent);
            state.flights.clear();
            state.retry.clear();
            state.next_expiry = Tick::MAX;
            (removed, retired, AuditKind::PurgeTenant)
        };
        increment(&mut state.stats.purges);
        state.log(
            config.audit_capacity,
            Audit {
                at: now,
                kind,
                generation,
                key: key.map(Into::into),
                version: None,
            },
        );
        Ok(Purge {
            generation,
            removed,
            retired_leases,
            disk_removed,
        })
    }

    pub fn collect(&self, tenant: &str, now: Tick) -> Result<usize> {
        let config = self.config.read().map_err(|_| Error::Lock)?;
        let limits = config.tenants.get(tenant).ok_or(Error::Tenant)?;
        let mut map = self.shard(tenant)?;
        let state = map.get_mut(tenant).ok_or(Error::Tenant)?;
        state.check_time(now)?;
        state.expire(now, &config, limits);
        state.retry.retain(|_, deadline| *deadline > now);
        let collected = state.memory.collect(now);
        add(&mut state.stats.collected, collected as u64);
        Ok(collected)
    }

    fn disk_lock(&self) -> Result<MutexGuard<'_, Disk>> {
        self.disk
            .as_ref()
            .ok_or(Error::Config("disk tier is disabled"))?
            .lock()
            .map_err(|_| Error::Lock)
    }

    pub fn disk_status(&self, tenant: &str) -> Result<DiskStatus> {
        let config = self.config.read().map_err(|_| Error::Lock)?;
        config.tenants.get(tenant).ok_or(Error::Tenant)?;
        self.disk_lock()?.status(tenant)
    }

    pub fn reconcile_disk(&self, tenant: &str, now: Tick) -> Result<DiskStatus> {
        let config = self.config.read().map_err(|_| Error::Lock)?;
        config.tenants.get(tenant).ok_or(Error::Tenant)?;
        let mut map = self.shard(tenant)?;
        let state = map.get_mut(tenant).ok_or(Error::Tenant)?;
        state.check_time(now)?;
        self.disk_lock()?.collect(tenant, now)
    }

    /// Reload timing, RAM quotas, audit capacity, and policy. Topology and worker
    /// limits are immutable because live callers may own origin work.
    pub fn reload(&self, replacement: Config) -> Result<()> {
        replacement.validate()?;
        let mut config = self.config.write().map_err(|_| Error::Lock)?;
        if config.shards != replacement.shards
            || config.max_key_bytes != replacement.max_key_bytes
            || config.max_payload_bytes != replacement.max_payload_bytes
            || !config.tenants.keys().eq(replacement.tenants.keys())
            || config.tenants.iter().any(|(name, limits)| {
                let proposed = &replacement.tenants[name];
                limits.disk_bytes != proposed.disk_bytes
                    || limits.queue_limit != proposed.queue_limit
                    || limits.workers != proposed.workers
            })
        {
            return Err(Error::Config("reload changes an immutable setting"));
        }

        let mut maps: Vec<_> = self
            .shards
            .iter()
            .map(|shard| shard.lock().map_err(|_| Error::Lock))
            .collect::<Result<_>>()?;
        for map in &mut maps {
            for (name, state) in map.iter_mut() {
                let bytes = replacement.tenants[name].ram_bytes;
                let evicted = if config.policy == replacement.policy {
                    state.memory.resize(bytes, replacement.window_percent)
                } else {
                    let evicted = state.memory.len() as u64;
                    state.memory =
                        Memory::new(replacement.policy, bytes, replacement.window_percent);
                    evicted
                };
                add(&mut state.stats.evicted, evicted);
                while state.audit.len() > replacement.audit_capacity {
                    state.audit.pop_front();
                }
                state.log(
                    replacement.audit_capacity,
                    Audit {
                        at: state.clock,
                        kind: AuditKind::Reload,
                        generation: state.sequence,
                        key: None,
                        version: None,
                    },
                );
            }
        }
        *config = replacement;
        Ok(())
    }

    pub fn stats(&self, tenant: &str) -> Result<Stats> {
        Ok(self
            .shard(tenant)?
            .get(tenant)
            .ok_or(Error::Tenant)?
            .stats())
    }

    pub fn audit(&self, tenant: &str) -> Result<Vec<Audit>> {
        Ok(self
            .shard(tenant)?
            .get(tenant)
            .ok_or(Error::Tenant)?
            .audit
            .iter()
            .cloned()
            .collect())
    }
}

fn check_key(key: &str, max_bytes: usize) -> Result<()> {
    if key.is_empty() || key.len() > max_bytes || key.chars().any(char::is_control) {
        return Err(Error::Key);
    }
    Ok(())
}

fn validated_object(
    config: &Config,
    now: Tick,
    old: Option<&Object>,
    reply: Origin,
) -> Result<Object> {
    let (body, version, freshness, origin_cost) = match reply {
        Origin::Value {
            body,
            version,
            freshness,
            cost,
        } => {
            if let Some(previous) = old {
                if version < previous.version
                    || (version == previous.version && body != previous.body)
                {
                    return Err(Error::Origin("version regressed or changed identity"));
                }
            }
            (body, version, freshness, cost)
        }
        Origin::Unchanged {
            version,
            freshness,
            cost: _,
        } => {
            let prior = old
                .filter(|entry| entry.version == version)
                .ok_or(Error::Origin(
                    "conditional response lacks matching predecessor",
                ))?;
            (prior.body.clone(), version, freshness, prior.origin_cost)
        }
        Origin::Failed | Origin::Bypass => unreachable!("handled before validation"),
    };
    if body.len() > config.max_payload_bytes {
        return Err(Error::Origin("payload exceeds configured bound"));
    }
    let negative = matches!(body, Body::Missing);
    let ttl = if negative {
        freshness.fresh.min(config.negative_ms)
    } else {
        freshness.fresh
    };
    let revalidate = if negative { 0 } else { freshness.revalidate };
    let on_error = if negative { 0 } else { freshness.on_error };
    let lifetime = ttl
        .checked_add(revalidate.max(on_error))
        .ok_or(Error::Overflow)?;
    if lifetime > config.max_lifetime_ms {
        return Err(Error::Origin("freshness exceeds configured bound"));
    }
    let fresh_until = now.checked_add(ttl).ok_or(Error::Overflow)?;
    let revalidate_until = fresh_until.checked_add(revalidate).ok_or(Error::Overflow)?;
    let error_until = fresh_until.checked_add(on_error).ok_or(Error::Overflow)?;
    Ok(Object {
        body,
        version,
        validated_at: now,
        fresh_until,
        revalidate_until,
        error_until,
        origin_cost,
    })
}
