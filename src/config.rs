use crate::{Error, Policy, Result, Tick};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const MIB: usize = 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tenant {
    pub ram_bytes: usize,
    pub disk_bytes: usize,
    pub queue_limit: usize,
    pub workers: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub schema: u32,
    pub shards: usize,
    pub max_key_bytes: usize,
    pub max_payload_bytes: usize,
    pub policy: Policy,
    pub window_percent: u8,
    pub lease_ms: Tick,
    pub retry_ms: Tick,
    pub negative_ms: Tick,
    pub max_lifetime_ms: Tick,
    pub audit_capacity: usize,
    pub tenants: BTreeMap<String, Tenant>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            schema: 1,
            shards: 4,
            max_key_bytes: 256,
            max_payload_bytes: 16 * 1024,
            policy: Policy::CostAware,
            window_percent: 10,
            lease_ms: 500,
            retry_ms: 100,
            negative_ms: 1_000,
            max_lifetime_ms: 86_400_000,
            audit_capacity: 64,
            tenants: ["alpha", "beta"]
                .into_iter()
                .map(|name| {
                    (
                        name.to_owned(),
                        Tenant {
                            ram_bytes: 128 * 1024,
                            disk_bytes: 0,
                            queue_limit: 8,
                            workers: 2,
                        },
                    )
                })
                .collect(),
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        if self.schema != 1 || !self.shards.is_power_of_two() || self.shards > 64 {
            return Err(Error::Config(
                "expected schema 1 and 1 to 64 power-of-two shards",
            ));
        }
        if !(1..=512).contains(&self.max_key_bytes) || !(1..=MIB).contains(&self.max_payload_bytes)
        {
            return Err(Error::Config("invalid key or payload bound"));
        }
        if !(1..=50).contains(&self.window_percent)
            || !(1..=60_000).contains(&self.lease_ms)
            || !(1..=60_000).contains(&self.retry_ms)
            || self.negative_ms > self.max_lifetime_ms
            || !(1..=604_800_000).contains(&self.max_lifetime_ms)
            || self.audit_capacity > 256
            || !(1..=64).contains(&self.tenants.len())
        {
            return Err(Error::Config(
                "invalid policy, timing, audit or tenant bound",
            ));
        }
        let mut ram = 0_u64;
        let mut disk = 0_u64;
        let mut queues = 0;
        for (name, tenant) in &self.tenants {
            if name.is_empty()
                || name.len() > 32
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                || tenant.ram_bytes > 128 * MIB
                || tenant.disk_bytes > 128 * MIB
                || !(1..=128).contains(&tenant.queue_limit)
                || !(1..=tenant.queue_limit.min(16)).contains(&tenant.workers)
            {
                return Err(Error::Config("invalid tenant name, quota or workers"));
            }
            ram += tenant.ram_bytes as u64;
            disk += tenant.disk_bytes as u64;
            queues += tenant.queue_limit;
        }
        if ram > 256 * MIB as u64
            || disk > 256 * MIB as u64
            || queues > 64 * MIB / self.max_payload_bytes
        {
            return Err(Error::Config(
                "aggregate capacity exceeds the process limits",
            ));
        }
        Ok(())
    }
}
