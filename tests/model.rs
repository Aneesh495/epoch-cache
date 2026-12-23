//! Small independent reference using a list recency order and explicit tokens.
use epoch_cache::*;
use std::collections::{BTreeMap, VecDeque};

#[derive(Clone, Copy)]
enum Step {
    A,
    B,
    C,
    Other,
    Advance,
    Fill,
    Duplicate,
    Failure,
    Purge,
    PurgeAll,
}

const STEPS: [Step; 10] = [
    Step::A,
    Step::B,
    Step::C,
    Step::Other,
    Step::Advance,
    Step::Fill,
    Step::Duplicate,
    Step::Failure,
    Step::Purge,
    Step::PurgeAll,
];

#[derive(Default)]
struct Spec {
    copies: VecDeque<(&'static str, u64, u64)>,
    current: BTreeMap<&'static str, (usize, u64)>,
    backoff: BTreeMap<&'static str, u64>,
}

impl Spec {
    fn lookup(&mut self, key: &'static str, now: u64, next: usize) -> (Class, Option<u64>, bool) {
        self.current.retain(|_, (_, expires)| *expires > now);
        let position = self.copies.iter().position(|(id, _, _)| *id == key);
        let saved = position.map(|index| self.copies[index]);
        let outage = self.backoff.get(key).is_some_and(|until| *until > now);
        let mut fresh = false;
        let stale = if let Some((_, _, made)) = saved {
            fresh = now < made + 2;
            if outage {
                now < made + 5
            } else {
                now < made + 3
            }
        } else {
            false
        };
        let mut started = false;
        let action = if fresh {
            Class::Fresh
        } else if outage {
            Class::Backoff
        } else if self.current.contains_key(key) {
            Class::Joined
        } else if self.current.len() == 2 {
            Class::QueueFull
        } else {
            self.current.insert(key, (next, now + 3));
            started = true;
            Class::Loading
        };
        if fresh || stale {
            let row = self.copies.remove(position.unwrap()).unwrap();
            self.copies.push_back(row);
            let class = if fresh {
                Class::Fresh
            } else if outage {
                Class::OutageStale
            } else {
                Class::Revalidating
            };
            return (class, Some(row.1), started);
        }
        (action, None, started)
    }

    fn finish(&mut self, key: &'static str, token: usize, now: u64, failure: bool) -> Completion {
        let Some(&(current, end)) = self.current.get(key) else {
            return Completion::Fenced;
        };
        if current != token {
            return Completion::Fenced;
        }
        self.current.remove(key);
        if now >= end {
            return Completion::Expired;
        }
        if failure {
            self.backoff.insert(key, now + 2);
            return Completion::OriginFailed;
        }
        self.backoff.remove(key);
        self.copies.retain(|(id, _, _)| key != *id);
        self.copies.push_back((key, 1, now));
        if self.copies.len() > 2 {
            self.copies.pop_front();
        }
        Completion::Stored
    }
}

fn evaluate(mut schedule: usize) {
    let mut config = Config {
        policy: Policy::Lru,
        lease_ms: 3,
        retry_ms: 2,
        audit_capacity: 0,
        ..Default::default()
    };
    for limits in config.tenants.values_mut() {
        limits.ram_bytes = 640;
        limits.queue_limit = 2;
    }
    let cache = Cache::new(config).unwrap();
    let mut copies = [Spec::default(), Spec::default()];
    let mut tokens: Vec<(usize, &'static str, Lease)> = Vec::new();
    let mut now = 1;
    let initial = [Step::A, Step::Fill];
    let tail = std::array::from_fn::<_, 4, _>(|_| {
        let op = STEPS[schedule % STEPS.len()];
        schedule /= STEPS.len();
        op
    });
    for operation in initial.into_iter().chain(tail) {
        match operation {
            Step::A | Step::B | Step::C | Step::Other => {
                let (tenant, key) = match operation {
                    Step::A => (0, "a"),
                    Step::B => (0, "b"),
                    Step::C => (0, "c"),
                    _ => (1, "a"),
                };
                let name = ["alpha", "beta"][tenant];
                let expected = copies[tenant].lookup(key, now, tokens.len());
                let result = cache
                    .begin(
                        name,
                        key,
                        now,
                        Constraint {
                            allow_stale: true,
                            ..Default::default()
                        },
                    )
                    .unwrap();
                assert_eq!(
                    (
                        result.class,
                        result.object.map(|object| object.version.revision),
                        result.lease.is_some()
                    ),
                    expected
                );
                if let Some(lease) = result.lease {
                    tokens.push((tenant, key, lease));
                }
            }
            Step::Advance => now += 3,
            Step::Fill | Step::Duplicate | Step::Failure => {
                let index = if matches!(operation, Step::Duplicate) {
                    0
                } else {
                    tokens.len() - 1
                };
                let (tenant, key, lease) = &tokens[index];
                let failure = matches!(operation, Step::Failure);
                let expected = copies[*tenant].finish(key, index, now, failure);
                let origin = if failure {
                    Origin::Failed
                } else {
                    Origin::Value {
                        body: Body::Value(b"payload".as_slice().into()),
                        version: Version {
                            epoch: 1,
                            revision: 1,
                        },
                        freshness: Freshness {
                            fresh: 2,
                            revalidate: 1,
                            on_error: 3,
                        },
                        cost: 10,
                    }
                };
                assert_eq!(cache.complete(lease, now, origin).unwrap(), expected);
            }
            Step::Purge => {
                copies[0].copies.retain(|(id, _, _)| *id != "a");
                copies[0].current.remove("a");
                copies[0].backoff.remove("a");
                cache.purge("alpha", "a", now).unwrap();
            }
            Step::PurgeAll => {
                copies[0] = Spec::default();
                cache.purge_tenant("alpha", now).unwrap();
            }
        }
        for (index, name) in ["alpha", "beta"].into_iter().enumerate() {
            let stats = cache.stats(name).unwrap();
            assert_eq!(stats.charged_bytes, copies[index].copies.len() * 320);
            assert_eq!(stats.in_flight, copies[index].current.len());
        }
    }
}

#[test]
fn enumerate_ten_thousand_interleavings_against_independent_contract() {
    for schedule in 0..STEPS.len().pow(4) {
        evaluate(schedule);
    }
}
