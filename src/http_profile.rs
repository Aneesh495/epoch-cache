//! Conservative checked profile for complete shared GET responses.
use crate::{Error, Freshness, Result, Tick};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpExchange {
    pub method: String,
    pub status: u16,
    pub request: BTreeMap<String, String>,
    pub response: BTreeMap<String, String>,
    pub sent_at_ms: Tick,
    pub received_at_ms: Tick,
    pub evaluated_at_ms: Tick,
}

fn normalized(headers: &BTreeMap<String, String>) -> Result<BTreeMap<String, &str>> {
    if headers.len() > 32 {
        return Err(Error::Http("too many header fields"));
    }
    let mut normalized = BTreeMap::new();
    let mut size = 0;
    for (name, value) in headers {
        size += name.len() + value.len();
        if size > 8192
            || name.is_empty()
            || name.len() > 64
            || value.len() > 2048
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
            || !value
                .bytes()
                .all(|byte| byte == b'\t' || (b' '..=b'~').contains(&byte))
        {
            return Err(Error::Http("invalid header name, value or size"));
        }
        if normalized
            .insert(name.to_ascii_lowercase(), value.as_str())
            .is_some()
        {
            return Err(Error::Http("duplicate header field"));
        }
    }
    Ok(normalized)
}

fn seconds(raw: &str) -> Result<Tick> {
    let value = raw.trim();
    let value = value
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .unwrap_or(value);
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Http("expected delta-seconds"));
    }
    value
        .parse::<Tick>()
        .ok()
        .and_then(|seconds| seconds.checked_mul(1000))
        .ok_or(Error::Http("delta-seconds exceeds the profile range"))
}

fn directives(raw: &str) -> Result<BTreeMap<String, Option<&str>>> {
    let mut result = BTreeMap::new();
    for directive in raw.split(',').map(str::trim) {
        let (name, argument) = match directive.split_once('=') {
            Some((name, value)) => (name.trim(), Some(value.trim())),
            None => (directive, None),
        };
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            || result.insert(name.to_ascii_lowercase(), argument).is_some()
        {
            return Err(Error::Http(
                "malformed or duplicate Cache-Control directive",
            ));
        }
    }
    Ok(result)
}

fn time_directive(cache: &BTreeMap<String, Option<&str>>, key: &str) -> Result<Option<Tick>> {
    cache
        .get(key)
        .map(|argument| {
            seconds(argument.ok_or(Error::Http("missing Cache-Control delta-seconds"))?)
        })
        .transpose()
}

/// Returns remaining freshness for use at evaluated_at_ms. Constructs a
/// conservative subset: variant, partial, authenticated and revalidation-only
/// exchanges require a caller with a fuller HTTP cache implementation.
pub fn evaluate(exchange: &HttpExchange) -> Result<Freshness> {
    if exchange.method != "GET" || !matches!(exchange.status, 200 | 404) {
        return Err(Error::Http("expected a complete GET 200 or 404"));
    }
    let request = normalized(&exchange.request)?;
    let response = normalized(&exchange.response)?;
    if [
        "authorization",
        "cookie",
        "range",
        "cache-control",
        "pragma",
        "if-none-match",
        "if-modified-since",
    ]
    .iter()
    .any(|name| request.contains_key(*name))
        || ["vary", "set-cookie", "content-range"]
            .iter()
            .any(|name| response.contains_key(*name))
    {
        return Err(Error::Http(
            "request or response requires unsupported cache semantics",
        ));
    }
    let raw = response
        .get("cache-control")
        .ok_or(Error::Http("explicit Cache-Control required"))?;
    let cache = directives(raw)?;
    for (name, argument) in &cache {
        match name.as_str() {
            "no-store" | "private" | "no-cache" => {
                return Err(Error::Http("response prohibits shared reuse"));
            }
            "public" | "must-revalidate" | "proxy-revalidate" | "no-transform" | "immutable"
                if argument.is_none() => {}
            "max-age" | "s-maxage" | "stale-while-revalidate" | "stale-if-error" => {}
            _ => return Err(Error::Http("unsupported Cache-Control directive")),
        }
    }
    let shared = time_directive(&cache, "s-maxage")?;
    let maximum = time_directive(&cache, "max-age")?;
    let lifetime = shared
        .or(maximum)
        .ok_or(Error::Http("explicit max-age or s-maxage required"))?;
    let mut revalidate = time_directive(&cache, "stale-while-revalidate")?.unwrap_or(0);
    let mut on_error = time_directive(&cache, "stale-if-error")?.unwrap_or(0);
    if shared.is_some()
        || cache.contains_key("must-revalidate")
        || cache.contains_key("proxy-revalidate")
        || exchange.status == 404
    {
        revalidate = 0;
        on_error = 0;
    }

    let received = exchange.received_at_ms;
    let response_delay = received
        .checked_sub(exchange.sent_at_ms)
        .ok_or(Error::Http("response precedes request"))?;
    let resident = exchange
        .evaluated_at_ms
        .checked_sub(received)
        .ok_or(Error::Http("evaluation precedes response"))?;
    let date = response.get("date").ok_or(Error::Http("Date required"))?;
    let date = httpdate::parse_http_date(date).map_err(|_| Error::Http("malformed Date"))?;
    let date_ms = date
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as Tick;
    let apparent_age = received.saturating_sub(date_ms);
    let age = response
        .get("age")
        .map(|raw| seconds(raw))
        .transpose()?
        .unwrap_or(0);
    let corrected = age
        .checked_add(response_delay)
        .ok_or(Error::Http("age overflow"))?;
    let current = apparent_age
        .max(corrected)
        .checked_add(resident)
        .ok_or(Error::Http("age overflow"))?;
    let fresh = lifetime
        .checked_sub(current)
        .filter(|remaining| *remaining > 0)
        .ok_or(Error::Http("freshness elapsed before admission"))?;
    Ok(Freshness {
        fresh,
        revalidate,
        on_error,
    })
}
