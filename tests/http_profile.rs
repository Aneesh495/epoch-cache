use epoch_cache::Freshness;
use epoch_cache::http_profile::{HttpExchange, evaluate};
use std::collections::BTreeMap;

fn exchange() -> HttpExchange {
    let stamp = 784_111_777_000;
    HttpExchange {
        method: "GET".into(),
        status: 200,
        request: BTreeMap::new(),
        response: BTreeMap::from([
            ("Date".into(), "Sun, 06 Nov 1994 08:49:37 GMT".into()),
            (
                "Cache-Control".into(),
                "max-age=60, stale-while-revalidate=20, stale-if-error=40".into(),
            ),
            ("Age".into(), "12".into()),
        ]),
        sent_at_ms: stamp + 6_000,
        received_at_ms: stamp + 8_000,
        evaluated_at_ms: stamp + 10_000,
    }
}

#[test]
fn corrected_age_includes_response_delay_and_resident_time() {
    assert_eq!(
        evaluate(&exchange()).unwrap(),
        Freshness {
            fresh: 44_000,
            revalidate: 20_000,
            on_error: 40_000
        }
    );
}

#[test]
fn shared_max_and_must_revalidate_disable_stale() {
    let mut input = exchange();
    input.response.insert(
        "Cache-Control".into(),
        "max-age=60, s-maxage=30, stale-if-error=40".into(),
    );
    assert_eq!(
        evaluate(&input).unwrap(),
        Freshness {
            fresh: 14_000,
            revalidate: 0,
            on_error: 0
        }
    );
}

#[test]
fn rejects_private_vary_mixed_case_duplicates_and_already_stale_or_partial() {
    let mut cases = vec![exchange(); 5];
    cases[0]
        .response
        .insert("Vary".into(), "Accept-Language".into());
    cases[1]
        .response
        .insert("Cache-Control".into(), "max-age=80, private".into());
    cases[2].response.insert("age".into(), "2".into());
    cases[3].evaluated_at_ms += 60_000;
    cases[4].status = 206;
    for input in cases {
        assert!(evaluate(&input).is_err());
    }
}
