use epoch_cache::*;
use std::sync::Arc;

fn version(revision: u64) -> Version {
    Version { epoch: 1, revision }
}

fn reply(revision: u64) -> Origin {
    Origin::Value {
        body: Body::Value(Arc::from([b'v'])),
        version: version(revision),
        freshness: Freshness {
            fresh: 10,
            revalidate: 10,
            on_error: 30,
        },
        cost: 20,
    }
}

#[test]
fn refresh_loses_race_to_purge_and_new_fill() {
    let cache = Cache::new(Config::default()).unwrap();
    let stale = Constraint {
        allow_stale: true,
        ..Default::default()
    };
    let initial = cache
        .begin("alpha", "asset", 1, stale)
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(
        cache.complete(&initial, 2, reply(1)).unwrap(),
        Completion::Stored
    );
    let read = cache.begin("alpha", "asset", 12, stale).unwrap();
    assert_eq!(read.class, Class::Revalidating);
    let slow = read.lease.unwrap();
    assert_eq!(slow.conditional(), Some(version(1)));
    assert_eq!(cache.purge("alpha", "asset", 13).unwrap().retired_leases, 1);
    let current = cache
        .begin("alpha", "asset", 14, stale)
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(
        cache.complete(&current, 15, reply(2)).unwrap(),
        Completion::Stored
    );
    assert_eq!(
        cache.complete(&slow, 16, reply(1)).unwrap(),
        Completion::Fenced
    );
    assert_eq!(
        cache
            .begin("alpha", "asset", 17, stale)
            .unwrap()
            .object
            .unwrap()
            .version,
        version(2)
    );
    assert_eq!(
        cache.begin("beta", "asset", 17, stale).unwrap().class,
        Class::Loading
    );
}

#[test]
fn outage_stale_has_an_exclusive_deadline_and_requires_opt_in() {
    let cache = Cache::new(Config::default()).unwrap();
    let stale = Constraint {
        allow_stale: true,
        ..Default::default()
    };
    let initial = cache
        .begin("alpha", "asset", 0, stale)
        .unwrap()
        .lease
        .unwrap();
    cache.complete(&initial, 0, reply(1)).unwrap();
    let slow = cache
        .begin("alpha", "asset", 10, stale)
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(
        cache.complete(&slow, 11, Origin::Failed).unwrap(),
        Completion::OriginFailed
    );
    assert_eq!(
        cache.begin("alpha", "asset", 39, stale).unwrap().class,
        Class::OutageStale
    );
    assert_eq!(
        cache
            .begin("alpha", "asset", 39, Constraint::default())
            .unwrap()
            .class,
        Class::Backoff
    );
    assert_eq!(
        cache.begin("alpha", "asset", 40, stale).unwrap().class,
        Class::Backoff
    );
    assert!(matches!(
        cache.begin("alpha", "asset", 39, stale),
        Err(Error::Clock)
    ));
}

#[test]
fn abandoned_leases_free_quota_and_late_results_cannot_replace_new_work() {
    let mut config = Config {
        lease_ms: 5,
        ..Default::default()
    };
    config.tenants.get_mut("alpha").unwrap().queue_limit = 2;
    let cache = Cache::new(config).unwrap();
    let constraint = Constraint::default();
    let a = cache
        .begin("alpha", "one", 1, constraint)
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(
        cache.begin("alpha", "one", 1, constraint).unwrap().class,
        Class::Joined
    );
    cache.begin("alpha", "two", 1, constraint).unwrap();
    assert_eq!(
        cache.begin("alpha", "three", 5, constraint).unwrap().class,
        Class::QueueFull
    );
    assert_eq!(
        cache.begin("alpha", "three", 6, constraint).unwrap().class,
        Class::Loading
    );
    assert_eq!(cache.complete(&a, 6, reply(1)).unwrap(), Completion::Fenced);
    assert_eq!(cache.stats("alpha").unwrap().expired, 2);
}

#[test]
fn bounds_are_checked_and_leases_do_not_cross_instances() {
    let config = Config::default();
    let first = Cache::new(config.clone()).unwrap();
    let second = Cache::new(config.clone()).unwrap();
    assert!(matches!(
        first.begin("alpha", "asset", u64::MAX, Constraint::default()),
        Err(Error::Overflow)
    ));
    let lease = first
        .begin("beta", "asset", 0, Constraint::default())
        .unwrap()
        .lease
        .unwrap();
    let oversized = Origin::Value {
        body: Body::Value(vec![0; config.max_payload_bytes + 1].into()),
        version: version(1),
        freshness: Freshness {
            fresh: 1,
            revalidate: 0,
            on_error: 0,
        },
        cost: 1,
    };
    assert!(matches!(
        first.complete(&lease, 0, oversized),
        Err(Error::Origin(_))
    ));
    assert_eq!(
        second.complete(&lease, 0, reply(1)).unwrap(),
        Completion::Fenced
    );
    assert_eq!(first.cancel(&lease, 0).unwrap(), Completion::Cancelled);
}

#[test]
fn compressed_keys_preserve_exact_unicode_and_payload_charges() {
    let mut config = Config {
        policy: Policy::Lru,
        ..Default::default()
    };
    config.tenants.get_mut("alpha").unwrap().ram_bytes = 640;
    let cache = Cache::new(config).unwrap();
    let constraint = Constraint::default();
    for (id, key) in ["1234567é-a", "1234567ê-a", "1234567é-b"]
        .into_iter()
        .enumerate()
    {
        let lease = cache
            .begin("alpha", key, 3, constraint)
            .unwrap()
            .lease
            .unwrap();
        cache.complete(&lease, 3, reply(id as u64)).unwrap();
    }
    let stats = cache.stats("alpha").unwrap();
    assert_eq!(
        (stats.resident, stats.charged_bytes, stats.evicted),
        (2, 640, 1)
    );
    assert_eq!(
        cache
            .begin("alpha", "1234567ê-a", 4, constraint)
            .unwrap()
            .object
            .unwrap()
            .version,
        version(1)
    );
    assert_eq!(
        cache
            .begin("alpha", "1234567é-a", 4, constraint)
            .unwrap()
            .class,
        Class::Loading
    );
}

#[test]
fn disk_survives_ram_eviction_and_purge_retires_durable_copy() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("disk.db");
    let mut config = Config::default();
    let alpha = config.tenants.get_mut("alpha").unwrap();
    alpha.disk_bytes = 4_096;
    alpha.ram_bytes = 0;
    let constraint = Constraint::default();
    let old_cache = Cache::open(config.clone(), &path, 0).unwrap();
    let lease = old_cache
        .begin("alpha", "asset", 1, constraint)
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(
        old_cache.complete(&lease, 1, reply(7)).unwrap(),
        Completion::DiskOnly
    );
    drop(old_cache);
    let cache = Cache::open(config.clone(), &path, 2).unwrap();
    assert_eq!(
        cache.begin("alpha", "asset", 3, constraint).unwrap().tier,
        Some(Tier::Disk)
    );
    let slow = cache
        .begin("alpha", "asset", 11, constraint)
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(cache.purge("alpha", "asset", 12).unwrap().disk_removed, 1);
    assert_eq!(
        cache.complete(&slow, 13, reply(7)).unwrap(),
        Completion::Fenced
    );
    drop(cache);
    let restarted = Cache::open(config, &path, 13).unwrap();
    assert_eq!(
        restarted
            .begin("alpha", "asset", 13, constraint)
            .unwrap()
            .class,
        Class::Loading
    );
}

#[test]
fn reload_is_validated_and_reduces_quota_without_retiring_live_leases() {
    let initial = Config {
        policy: Policy::Lru,
        ..Default::default()
    };
    let cache = Cache::new(initial.clone()).unwrap();
    let constraint = Constraint::default();
    let lease = cache
        .begin("alpha", "asset", 1, constraint)
        .unwrap()
        .lease
        .unwrap();
    let mut replacement = initial.clone();
    replacement.tenants.get_mut("alpha").unwrap().workers = 1;
    assert!(cache.reload(replacement).is_err());
    assert_eq!(cache.config().unwrap(), initial);
    let mut replacement = initial.clone();
    replacement.tenants.get_mut("alpha").unwrap().ram_bytes = 0;
    cache.reload(replacement).unwrap();
    assert_eq!(
        cache.complete(&lease, 2, reply(1)).unwrap(),
        Completion::Rejected
    );
    assert_eq!(cache.stats("alpha").unwrap().charged_bytes, 0);
}

#[test]
fn failed_disk_purge_preserves_ram_until_a_durable_retry() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("disk.db");
    let mut config = Config::default();
    config.tenants.get_mut("alpha").unwrap().disk_bytes = 4_096;
    let cache = Cache::open(config, &path, 0).unwrap();
    let constraint = Constraint::default();
    let lease = cache
        .begin("alpha", "object", 1, constraint)
        .unwrap()
        .lease
        .unwrap();
    cache.complete(&lease, 1, reply(1)).unwrap();
    let blocker = rusqlite::Connection::open(&path).unwrap();
    blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
    assert!(matches!(
        cache.purge("alpha", "object", 2),
        Err(Error::Disk(_))
    ));
    assert_eq!(cache.stats("alpha").unwrap().purges, 0);
    assert_eq!(
        cache.begin("alpha", "object", 2, constraint).unwrap().class,
        Class::Fresh
    );
    blocker.execute_batch("ROLLBACK").unwrap();
    assert_eq!(cache.purge("alpha", "object", 3).unwrap().disk_removed, 1);
    assert_eq!(
        cache.begin("alpha", "object", 4, constraint).unwrap().class,
        Class::Loading
    );
}

#[test]
fn negative_entries_expire_and_never_satisfy_a_higher_origin_floor() {
    let cache = Cache::new(Config {
        negative_ms: 5,
        ..Default::default()
    })
    .unwrap();
    let key = "gone";
    let active = Constraint {
        allow_stale: true,
        ..Default::default()
    };
    let lease = cache.begin("alpha", key, 0, active).unwrap().lease.unwrap();
    let absent = Origin::Value {
        body: Body::Missing,
        version: version(2),
        freshness: Freshness {
            fresh: 800,
            revalidate: 50,
            on_error: 100,
        },
        cost: 10,
    };
    assert_eq!(
        cache.complete(&lease, 0, absent).unwrap(),
        Completion::Stored
    );
    assert_eq!(
        cache.begin("alpha", key, 4, active).unwrap().class,
        Class::Negative
    );
    let newer = Constraint {
        min_version: version(3),
        allow_stale: true,
    };
    let pending = cache.begin("alpha", key, 4, newer).unwrap();
    assert!(pending.object.is_none());
    assert_eq!(pending.class, Class::Loading);
    cache
        .complete(&pending.lease.unwrap(), 4, Origin::Failed)
        .unwrap();
    assert_eq!(
        cache.begin("alpha", key, 5, active).unwrap().class,
        Class::Backoff
    );
}

#[test]
fn started_expiry_enables_outage_stale_whichever_operation_observes_it_first() {
    for finish_first in [false, true] {
        let config = Config {
            lease_ms: 5,
            retry_ms: 7,
            ..Default::default()
        };
        let cache = Cache::new(config).unwrap();
        let stale = Constraint {
            allow_stale: true,
            ..Default::default()
        };
        let leased = cache
            .begin("alpha", "deadline", 0, stale)
            .unwrap()
            .lease
            .unwrap();
        cache.complete(&leased, 0, reply(1)).unwrap();
        let leased = cache
            .begin("alpha", "deadline", 10, stale)
            .unwrap()
            .lease
            .unwrap();
        assert!(cache.start_origin(&leased, 11).unwrap());
        assert!(!cache.start_origin(&leased, 11).unwrap());
        if finish_first {
            assert_eq!(
                cache.complete(&leased, 15, reply(2)).unwrap(),
                Completion::Expired
            );
        }
        let observed = cache.begin("alpha", "deadline", 15, stale).unwrap();
        assert_eq!(observed.class, Class::OutageStale);
        assert_eq!(observed.object.unwrap().version, version(1));
        assert!(observed.lease.is_none());
        assert_eq!(
            cache.complete(&leased, 15, reply(2)).unwrap(),
            Completion::Fenced
        );
        assert_eq!(cache.stats("alpha").unwrap().origin_timeouts, 1);
        assert_eq!(
            cache
                .audit("alpha")
                .unwrap()
                .iter()
                .filter(|entry| entry.kind == AuditKind::OriginTimeout)
                .count(),
            1
        );
        assert_eq!(
            cache.begin("alpha", "deadline", 22, stale).unwrap().class,
            Class::Loading
        );
    }
}

#[test]
fn queued_or_purged_lease_expiry_never_introduces_outage_backoff() {
    let cache = Cache::new(Config {
        lease_ms: 3,
        ..Default::default()
    })
    .unwrap();
    let strict = Constraint::default();
    let queued = cache
        .begin("alpha", "key", 1, strict)
        .unwrap()
        .lease
        .unwrap();
    assert!(!cache.start_origin(&queued, 4).unwrap());
    let running = cache
        .begin("alpha", "key", 4, strict)
        .unwrap()
        .lease
        .unwrap();
    assert!(cache.start_origin(&running, 4).unwrap());
    cache.purge("alpha", "key", 5).unwrap();
    assert_eq!(cache.cancel(&running, 7).unwrap(), Completion::Fenced);
    assert_eq!(cache.stats("alpha").unwrap().origin_timeouts, 0);
    assert_eq!(
        cache.begin("alpha", "key", 7, strict).unwrap().class,
        Class::Loading
    );
}

#[test]
fn aggregate_quota_rejects_more_than_a_32_bit_address_space() {
    let mut config = Config::default();
    let limits = Tenant {
        ram_bytes: 128 * 1024 * 1024,
        disk_bytes: 0,
        workers: 1,
        queue_limit: 1,
    };
    config.tenants = (0..64)
        .map(|id| (format!("tenant-{id}"), limits.clone()))
        .collect();
    assert!(matches!(config.validate(), Err(Error::Config(_))));
    for limits in config.tenants.values_mut() {
        limits.disk_bytes = limits.ram_bytes;
        limits.ram_bytes = 0;
    }
    assert!(matches!(config.validate(), Err(Error::Config(_))));
}
