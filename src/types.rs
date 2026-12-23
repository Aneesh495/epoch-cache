use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid configuration: {0}")]
    Config(&'static str),
    #[error("unknown tenant")]
    Tenant,
    #[error("invalid cache key")]
    Key,
    #[error("clock regressed for this tenant")]
    Clock,
    #[error("counter or deadline would overflow")]
    Overflow,
    #[error("invalid origin response: {0}")]
    Origin(&'static str),
    #[error("cache state lock is poisoned")]
    Lock,
    #[error("disk tier: {0}")]
    Disk(String),
    #[error("unsupported HTTP profile: {0}")]
    Http(&'static str),
}

pub type Result<T> = std::result::Result<T, Error>;
pub type Tick = u64;

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub epoch: u64,
    pub revision: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Freshness {
    pub fresh: Tick,
    pub revalidate: Tick,
    pub on_error: Tick,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Body {
    Value(Arc<[u8]>),
    Missing,
}

impl Body {
    pub fn len(&self) -> usize {
        match self {
            Self::Value(bytes) => bytes.len(),
            Self::Missing => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Object {
    pub body: Body,
    pub version: Version,
    pub validated_at: Tick,
    pub fresh_until: Tick,
    pub revalidate_until: Tick,
    pub error_until: Tick,
    pub origin_cost: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Origin {
    Value {
        body: Body,
        version: Version,
        freshness: Freshness,
        cost: u32,
    },
    Unchanged {
        version: Version,
        freshness: Freshness,
        cost: u32,
    },
    Failed,
    /// An origin response outside the cache contract. Remove any previous copy.
    Bypass,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Constraint {
    pub min_version: Version,
    pub allow_stale: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    Fresh,
    Negative,
    Revalidating,
    OutageStale,
    Loading,
    Joined,
    Backoff,
    QueueFull,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    Ram,
    Disk,
}

#[derive(Clone, Debug)]
pub struct Lease {
    pub(crate) cache: u64,
    pub(crate) id: u64,
    pub(crate) tenant: Box<str>,
    pub(crate) key: Box<str>,
    pub(crate) deadline: Tick,
    pub(crate) conditional: Option<Version>,
}

impl Lease {
    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
    pub fn key(&self) -> &str {
        &self.key
    }
    pub fn deadline(&self) -> Tick {
        self.deadline
    }
    pub fn conditional(&self) -> Option<Version> {
        self.conditional
    }
}

#[derive(Debug)]
pub struct Read {
    pub class: Class,
    pub object: Option<Object>,
    pub tier: Option<Tier>,
    pub lease: Option<Lease>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Completion {
    Stored,
    DiskOnly,
    Rejected,
    OriginFailed,
    Fenced,
    Expired,
    Cancelled,
    Bypassed,
}
