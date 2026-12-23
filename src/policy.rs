use crate::Object;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::hash::{BuildHasher, RandomState};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    Lru,
    Lfu,
    Window,
    CostBaseline,
    CostAware,
}

const SKETCH_WIDTH: usize = 512;
const SKETCH_PERIOD: u32 = 4_096;
type Rank = (u128, u64, u64);

struct Sketch {
    counters: [[u8; SKETCH_WIDTH]; 4],
    samples: u32,
}

impl Default for Sketch {
    fn default() -> Self {
        Self {
            counters: [[0; SKETCH_WIDTH]; 4],
            samples: 0,
        }
    }
}

impl Sketch {
    fn indexes(hash: u64) -> [usize; 4] {
        [0, 16, 32, 48].map(|offset| ((hash >> offset) as usize) & (SKETCH_WIDTH - 1))
    }

    fn record(&mut self, hash: u64) {
        if self.samples == SKETCH_PERIOD {
            for count in self.counters.iter_mut().flatten() {
                *count /= 2;
            }
            self.samples /= 2;
        }
        self.samples += 1;
        for (row, index) in self.counters.iter_mut().zip(Self::indexes(hash)) {
            row[index] = row[index].saturating_add(1);
        }
    }

    fn estimate(&self, hash: u64) -> u8 {
        self.counters
            .iter()
            .zip(Self::indexes(hash))
            .map(|(row, index)| row[index])
            .min()
            .unwrap_or(0)
    }
}

struct Entry {
    key: Box<str>,
    object: Object,
    weight: usize,
    hits: u32,
    tick: u64,
    rank: Rank,
    window: bool,
}

#[derive(Default)]
pub(crate) struct Admission {
    pub stored: bool,
    pub evictions: u64,
}

pub(crate) struct Memory {
    directory: crate::directory::Directory<u64>,
    entries: HashMap<u64, Entry>,
    main: BTreeSet<Rank>,
    window: BTreeSet<Rank>,
    window_used: usize,
    used: usize,
    policy: Policy,
    budget: usize,
    window_budget: usize,
    sketch: Sketch,
}

pub(crate) fn weight(key: &str, object: &Object) -> usize {
    // Conservative accounting charge with rounded variable-size object classes.
    (object.body.len() + key.len() * 2 + 256).next_multiple_of(64)
}

// Replays need the same decisions across processes. Exact directory lookup uses a
// randomized hasher. The bounded frequency sketch uses a fixed, separate mixer.
fn frequency_hash(key: &str) -> u64 {
    const MIX: u64 = 0x9e37_79b1_85eb_ca87;
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in key.bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
    }
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(MIX);
    hash ^ (hash >> 29)
}

pub(crate) fn shard_index(hasher: &RandomState, tenant: &str, count: usize) -> usize {
    (hasher.hash_one(tenant) as usize) & (count - 1)
}

impl Memory {
    pub fn new(policy: Policy, budget: usize, window_percent: u8) -> Self {
        Self {
            directory: Default::default(),
            entries: HashMap::new(),
            main: BTreeSet::new(),
            window: BTreeSet::new(),
            window_used: 0,
            used: 0,
            policy,
            budget,
            window_budget: budget * usize::from(window_percent) / 100,
            sketch: Default::default(),
        }
    }

    pub fn observe(&mut self, key: &str) {
        if matches!(self.policy, Policy::Window | Policy::CostAware) {
            self.sketch.record(frequency_hash(key));
        }
    }

    pub fn get(&self, key: &str) -> Option<&Object> {
        self.entries
            .get(self.directory.get(key)?)
            .map(|entry| &entry.object)
    }

    pub fn touch(&mut self, key: &str, tick: u64) {
        let Some(&id) = self.directory.get(key) else {
            return;
        };
        let entry = self.entries.get_mut(&id).expect("directory entry");
        let index = if entry.window {
            &mut self.window
        } else {
            &mut self.main
        };
        index.remove(&entry.rank);
        entry.hits = entry.hits.saturating_add(1);
        entry.tick = tick;
        entry.rank = Self::rank(self.policy, id, entry);
        index.insert(entry.rank);
    }

    pub fn remove(&mut self, key: &str) -> Option<Object> {
        let id = *self.directory.get(key)?;
        Some(self.remove_id(id).object)
    }

    fn remove_id(&mut self, id: u64) -> Entry {
        let entry = self.entries.remove(&id).expect("policy index entry");
        self.directory.remove(&entry.key);
        self.used -= entry.weight;
        if entry.window {
            self.window.remove(&entry.rank);
            self.window_used -= entry.weight;
        } else {
            self.main.remove(&entry.rank);
        }
        entry
    }

    fn rank(policy: Policy, id: u64, entry: &Entry) -> Rank {
        let score = match policy {
            _ if entry.window => 0,
            Policy::Lru => 0,
            Policy::Lfu | Policy::Window => u128::from(entry.hits),
            Policy::CostBaseline => {
                (u128::from(entry.object.origin_cost) << 32) / entry.weight as u128
            }
            Policy::CostAware => {
                ((u128::from(entry.hits) * u128::from(entry.object.origin_cost.max(1))) << 32)
                    / entry.weight as u128
            }
        };
        (score, entry.tick, id)
    }

    fn victim(&self) -> u64 {
        self.main
            .first()
            .or_else(|| self.window.first())
            .expect("resident victim")
            .2
    }

    pub fn insert(&mut self, key: &str, object: Object, tick: u64) -> Admission {
        self.remove(key);
        let weight = weight(key, &object);
        if weight > self.budget {
            return Admission::default();
        }

        let window = matches!(self.policy, Policy::Window | Policy::CostAware);
        let mut entry = Entry {
            key: key.into(),
            object,
            weight,
            hits: 1,
            tick,
            rank: (0, 0, 0),
            window,
        };
        entry.rank = Self::rank(self.policy, tick, &entry);
        self.directory.insert(key, tick);
        self.used += weight;
        if window {
            self.window.insert(entry.rank);
            self.window_used += weight;
        } else {
            self.main.insert(entry.rank);
        }
        self.entries.insert(tick, entry);

        let mut evictions = 0;
        while self.window_used > self.window_budget {
            let candidate = self.window.first().expect("window candidate").2;
            let candidate_entry = &self.entries[&candidate];
            let main_budget = self
                .budget
                .saturating_sub(self.window_used - candidate_entry.weight);
            if candidate_entry.weight > main_budget {
                self.remove_id(candidate);
                evictions += u64::from(candidate != tick);
                continue;
            }
            let needed = self.used.saturating_sub(self.budget);
            let mut freed = 0;
            let mut victims = Vec::new();
            let mut victim_value = 0;
            for &(_, _, id) in &self.main {
                if freed >= needed {
                    break;
                }
                let victim = &self.entries[&id];
                freed += victim.weight;
                victims.push(id);
                victim_value += self.estimated_value(victim);
            }
            if freed < needed
                || (needed != 0 && self.estimated_value(candidate_entry) <= victim_value)
            {
                self.remove_id(candidate);
                evictions += u64::from(candidate != tick);
                continue;
            }
            for victim in victims {
                self.remove_id(victim);
                evictions += 1;
            }
            let entry = self.entries.get_mut(&candidate).expect("window member");
            self.window.remove(&entry.rank);
            self.window_used -= entry.weight;
            entry.window = false;
            entry.rank = Self::rank(self.policy, candidate, entry);
            self.main.insert(entry.rank);
        }
        while self.used > self.budget {
            let victim = self.victim();
            self.remove_id(victim);
            evictions += u64::from(victim != tick);
        }
        Admission {
            stored: self.entries.contains_key(&tick),
            evictions,
        }
    }

    fn estimated_value(&self, entry: &Entry) -> u64 {
        let count = u64::from(self.sketch.estimate(frequency_hash(&entry.key)).max(1));
        let cost = match self.policy {
            Policy::CostAware => u64::from(entry.object.origin_cost.max(1)),
            _ => 1,
        };
        count * cost
    }

    pub fn resize(&mut self, budget: usize, window_percent: u8) -> u64 {
        self.budget = budget;
        self.window_budget = budget * usize::from(window_percent) / 100;
        let mut evicted = 0;
        while self.window_used > self.window_budget {
            self.remove_id(self.window.first().expect("window victim").2);
            evicted += 1;
        }
        while self.used > budget {
            self.remove_id(self.victim());
            evicted += 1;
        }
        evicted
    }

    pub fn used(&self) -> usize {
        self.used
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    // Bounded maintenance for cold expired objects. Every call examines at most
    // the current resident set and deletes all copies with elapsed serve windows.
    pub fn collect(&mut self, now: u64) -> usize {
        let expired: Vec<_> = self
            .entries
            .iter()
            .filter_map(|(&id, entry)| {
                let last = entry.object.revalidate_until.max(entry.object.error_until);
                (last <= now).then_some(id)
            })
            .collect();
        for id in &expired {
            self.remove_id(*id);
        }
        expired.len()
    }
}
