#![forbid(unsafe_code)]

use axum::body::Body as HttpBody;
use axum::extract::{DefaultBodyLimit, Path as RoutePath, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router, middleware};
use epoch_cache::http_profile::{HttpExchange, evaluate};
use epoch_cache::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::io::Read as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

pub type ServerResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Debug)]
struct ApiError(StatusCode, &'static str, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(serde_json::json!({"error": self.1, "message": self.2})),
        )
            .into_response()
    }
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        let (status, kind) = match &error {
            Error::Tenant => (StatusCode::NOT_FOUND, "unknown_tenant"),
            Error::Disk(_) | Error::Lock => {
                (StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable")
            }
            Error::Clock => (StatusCode::CONFLICT, "clock_regression"),
            _ => (StatusCode::UNPROCESSABLE_ENTITY, "invalid_request"),
        };
        Self(status, kind, error.to_string())
    }
}

type ApiResult<T> = std::result::Result<T, ApiError>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    admin: String,
    tenants: BTreeMap<String, String>,
}

impl Credentials {
    fn check(&self, config: &Config) -> ServerResult<()> {
        let tokens: Vec<_> = std::iter::once(&self.admin)
            .chain(self.tenants.values())
            .collect();
        if !self.tenants.keys().eq(config.tenants.keys())
            || tokens.iter().any(|token| {
                !(24..=128).contains(&token.len())
                    || !token.bytes().all(|byte| byte.is_ascii_graphic())
            })
            || tokens
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != tokens.len()
        {
            return Err(
                "credentials require distinct 24 to 128 byte tokens for admin and every tenant"
                    .into(),
            );
        }
        Ok(())
    }
}

struct Clock {
    base: Tick,
    start: Instant,
}

impl Clock {
    fn start() -> ServerResult<Self> {
        Ok(Self {
            base: SystemTime::now()
                .duration_since(UNIX_EPOCH)?
                .as_millis()
                .try_into()?,
            start: Instant::now(),
        })
    }
    fn now(&self) -> Tick {
        self.base
            .saturating_add(self.start.elapsed().as_millis() as Tick)
    }
}

#[derive(Clone)]
struct ModeledObject {
    body: Body,
    version: Version,
    freshness: Freshness,
    cost: u32,
    delay_ms: u64,
    available: bool,
    http: Option<HttpExchange>,
}

#[derive(Default, Clone, Serialize)]
struct Work {
    scheduled: u64,
    rejected: u64,
    origin_calls: u64,
    origin_cost: u64,
    origin_finished: u64,
    queued_deadline: u64,
    skipped_retired: u64,
    origin_deadline: u64,
    completed: u64,
    errors: u64,
    in_system: usize,
    peak_system: usize,
    active: usize,
    peak_active: usize,
}

#[derive(Default)]
struct RuntimeData {
    objects: HashMap<String, ModeledObject>,
    source_bytes: usize,
    work: Work,
}

struct Runtime {
    limits: Tenant,
    slots: Arc<Semaphore>,
    workers: Arc<Semaphore>,
    data: Mutex<RuntimeData>,
}

impl Runtime {
    fn data(&self) -> ApiResult<MutexGuard<'_, RuntimeData>> {
        self.data.lock().map_err(|_| Error::Lock.into())
    }
}

struct Shared {
    cache: Cache,
    clock: Clock,
    credentials: Option<Credentials>,
    tenants: BTreeMap<String, Arc<Runtime>>,
    viewer: Option<Viewer>,
    requests: Semaphore,
}

struct Viewer {
    html: Vec<u8>,
    css: Vec<u8>,
    script: Vec<u8>,
    sample: Option<Vec<u8>>,
}

type App = Arc<Shared>;

impl Shared {
    fn authorize(&self, headers: &HeaderMap, tenant: Option<&str>) -> ApiResult<()> {
        let Some(store) = &self.credentials else {
            return Ok(());
        };
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .filter(|token| token.len() <= 128);
        if let Some(token) = token {
            let equals = |expected: &str| token.as_bytes().ct_eq(expected.as_bytes()).into();
            if equals(&store.admin)
                || tenant
                    .and_then(|name| store.tenants.get(name))
                    .is_some_and(|value| equals(value))
            {
                return Ok(());
            }
        }
        Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "A scoped bearer token is required.".into(),
        ))
    }

    fn runtime(&self, tenant: &str) -> ApiResult<Arc<Runtime>> {
        self.tenants
            .get(tenant)
            .cloned()
            .ok_or_else(|| Error::Tenant.into())
    }
}

fn read_bounded(path: &Path, limit: usize) -> ServerResult<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err("input file exceeds its byte limit".into());
    }
    Ok(bytes)
}

pub fn load_config(path: Option<&Path>) -> ServerResult<Config> {
    let config = match path {
        Some(path) => serde_json::from_slice(&read_bounded(path, 65_536)?)?,
        None => Config::default(),
    };
    config.validate()?;
    Ok(config)
}

pub async fn serve(
    bind: SocketAddr,
    config: Config,
    disk: Option<PathBuf>,
    credentials: Option<PathBuf>,
    viewer: Option<PathBuf>,
) -> ServerResult<()> {
    let credentials = credentials
        .map(|path| -> ServerResult<Credentials> {
            Ok(serde_json::from_slice(&read_bounded(&path, 65_536)?)?)
        })
        .transpose()?;
    if let Some(credentials) = &credentials {
        credentials.check(&config)?;
    }
    if !bind.ip().is_loopback() && credentials.is_none() {
        return Err("a non-loopback bind requires --credentials and a TLS terminator".into());
    }
    let viewer = viewer
        .map(|path| -> ServerResult<Viewer> {
            Ok(Viewer {
                html: read_bounded(&path.join("index.html"), 262_144)?,
                css: read_bounded(&path.join("style.css"), 262_144)?,
                script: read_bounded(&path.join("app.js"), 524_288)?,
                sample: path
                    .join("sample.json")
                    .is_file()
                    .then(|| read_bounded(&path.join("sample.json"), 1_048_576))
                    .transpose()?,
            })
        })
        .transpose()?;
    let clock = Clock::start()?;
    let cache = match disk {
        Some(path) => Cache::open(config.clone(), &path, clock.now())?,
        None => Cache::new(config.clone())?,
    };
    let tenants = config
        .tenants
        .iter()
        .map(|(name, limits)| {
            (
                name.clone(),
                Arc::new(Runtime {
                    limits: limits.clone(),
                    slots: Arc::new(Semaphore::new(limits.queue_limit)),
                    workers: Arc::new(Semaphore::new(limits.workers)),
                    data: Mutex::new(RuntimeData::default()),
                }),
            )
        })
        .collect();
    let body_limit = config.max_payload_bytes * 6 + 16_384;
    let app = Arc::new(Shared {
        cache,
        clock,
        credentials,
        tenants,
        viewer,
        requests: Semaphore::new(16),
    });
    let router = Router::new()
        .route("/", get(index))
        .route("/style.css", get(styles))
        .route("/app.js", get(script))
        .route("/sample.json", get(sample))
        .route(
            "/health",
            get(|| async { Json(serde_json::json!({"status":"ready","schema":1})) }),
        )
        .route("/api/cache/{tenant}/{key}", get(fetch).delete(purge_key))
        .route("/api/cache/{tenant}", axum::routing::delete(purge_tenant))
        .route("/api/origin/{tenant}/{key}", axum::routing::put(set_origin))
        .route("/api/ops/{tenant}", get(ops))
        .route("/api/ops/{tenant}/reconcile", post(reconcile))
        .route(
            "/api/config",
            get(config_read)
                .put(config_write)
                .layer(DefaultBodyLimit::max(65_536)),
        )
        .route("/api/http-profile", post(http_profile))
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&app),
            request_budget,
        ))
        .layer(middleware::map_response(
            |mut response: Response| async move {
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static("no-store"),
                );
                response.headers_mut().insert(
                    header::X_CONTENT_TYPE_OPTIONS,
                    header::HeaderValue::from_static("nosniff"),
                );
                response.headers_mut().insert(
                    header::CONTENT_SECURITY_POLICY,
                    header::HeaderValue::from_static(
                        "default-src 'self'; frame-ancestors 'none'; base-uri 'none'",
                    ),
                );
                response
            },
        ))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    println!("listening http://{}", listener.local_addr()?);
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn request_budget(State(app): State<App>, request: Request, next: Next) -> Response {
    let header_bytes: usize = request
        .headers()
        .iter()
        .map(|(name, value)| name.as_str().len() + value.as_bytes().len())
        .sum();
    if header_bytes > 8192 || request.headers().len() > 64 {
        return ApiError(
            StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            "header_limit",
            "Request headers exceed the service limit.".into(),
        )
        .into_response();
    }
    if request
        .uri()
        .path_and_query()
        .is_some_and(|uri| uri.as_str().len() > 4096)
    {
        return ApiError(
            StatusCode::URI_TOO_LONG,
            "uri_limit",
            "Request URI exceeds the service limit.".into(),
        )
        .into_response();
    }
    let Ok(_permit) = app.requests.try_acquire() else {
        return ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "request_limit",
            "The service request budget is full.".into(),
        )
        .into_response();
    };
    next.run(request).await
}

fn asset(app: &App, get: impl FnOnce(&Viewer) -> &[u8], format: &'static str) -> Response {
    app.viewer.as_ref().map_or_else(
        || {
            (
                StatusCode::NOT_FOUND,
                "Start with --viewer to serve the trace viewer.",
            )
                .into_response()
        },
        |viewer| {
            (
                [(header::CONTENT_TYPE, format)],
                HttpBody::from(get(viewer).to_vec()),
            )
                .into_response()
        },
    )
}

async fn index(State(app): State<App>) -> Response {
    asset(&app, |viewer| &viewer.html, "text/html; charset=utf-8")
}
async fn styles(State(app): State<App>) -> Response {
    asset(&app, |viewer| &viewer.css, "text/css; charset=utf-8")
}
async fn script(State(app): State<App>) -> Response {
    asset(
        &app,
        |viewer| &viewer.script,
        "text/javascript; charset=utf-8",
    )
}

async fn sample(State(app): State<App>) -> Response {
    match app
        .viewer
        .as_ref()
        .and_then(|viewer| viewer.sample.as_ref())
    {
        Some(data) => (
            [(header::CONTENT_TYPE, "application/json")],
            HttpBody::from(data.clone()),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadQuery {
    #[serde(default)]
    stale: bool,
    #[serde(default)]
    epoch: u64,
    #[serde(default)]
    revision: u64,
}

#[derive(Serialize)]
struct FetchResponse {
    class: &'static str,
    tier: Option<Tier>,
    generation: Option<u64>,
    version: Option<Version>,
    payload_bytes: Option<usize>,
    body_utf8: Option<String>,
    validated_at: Option<Tick>,
    missing: bool,
}

async fn fetch(
    State(app): State<App>,
    RoutePath((tenant, key)): RoutePath<(String, String)>,
    Query(query): Query<ReadQuery>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    app.authorize(&headers, Some(&tenant))?;
    let runtime = app.runtime(&tenant)?;
    let constraint = Constraint {
        min_version: Version {
            epoch: query.epoch,
            revision: query.revision,
        },
        allow_stale: query.stale,
    };
    let mut data = runtime.data()?;
    let mut read = app
        .cache
        .begin(&tenant, &key, app.clock.now(), constraint)?;
    let mut generation = None;
    if let Some(lease) = read.lease {
        match Arc::clone(&runtime.slots).try_acquire_owned() {
            Ok(slot) => {
                generation = Some(lease.id());
                data.work.scheduled += 1;
                data.work.in_system += 1;
                data.work.peak_system = data.work.peak_system.max(data.work.in_system);
                tokio::spawn(refresh(Arc::clone(&app), Arc::clone(&runtime), lease, slot));
            }
            Err(_) => {
                data.work.rejected += 1;
                app.cache.cancel(&lease, app.clock.now())?;
                if read.object.is_none() {
                    read.class = Class::QueueFull;
                }
            }
        }
    }
    let (code, class) = match read.class {
        Class::Fresh => (StatusCode::OK, "fresh"),
        Class::Negative => (StatusCode::NOT_FOUND, "negative"),
        Class::Revalidating => (StatusCode::OK, "revalidating"),
        Class::OutageStale => (StatusCode::OK, "outage_stale"),
        Class::Loading => (StatusCode::ACCEPTED, "loading"),
        Class::Joined => (StatusCode::ACCEPTED, "joined"),
        Class::Backoff => (StatusCode::SERVICE_UNAVAILABLE, "backoff"),
        Class::QueueFull => (StatusCode::TOO_MANY_REQUESTS, "queue_full"),
    };
    let object = read.object.as_ref();
    let body_utf8 = object.and_then(|entry| match &entry.body {
        Body::Value(bytes) => std::str::from_utf8(bytes).ok().map(str::to_owned),
        Body::Missing => None,
    });
    Ok((
        code,
        Json(FetchResponse {
            class,
            generation,
            tier: read.tier,
            version: object.map(|entry| entry.version),
            payload_bytes: object.map(|entry| entry.body.len()),
            validated_at: object.map(|entry| entry.validated_at),
            missing: object.is_some_and(|entry| matches!(entry.body, Body::Missing)),
            body_utf8,
        }),
    )
        .into_response())
}

async fn refresh(
    app: App,
    runtime: Arc<Runtime>,
    lease: Lease,
    _slot: tokio::sync::OwnedSemaphorePermit,
) {
    let left = || Duration::from_millis(lease.deadline().saturating_sub(app.clock.now()));
    let permit = tokio::time::timeout(left(), Arc::clone(&runtime.workers).acquire_owned()).await;
    let Ok(Ok(_worker)) = permit else {
        if let Ok(mut data) = runtime.data() {
            data.work.queued_deadline += 1;
            data.work.in_system -= 1;
            if app.cache.cancel(&lease, app.clock.now()).is_err() {
                data.work.errors += 1;
            }
        }
        return;
    };

    let object = {
        let Ok(mut data) = runtime.data() else {
            return;
        };
        if app.clock.now() >= lease.deadline() {
            data.work.queued_deadline += 1;
            data.work.in_system -= 1;
            if app.cache.cancel(&lease, app.clock.now()).is_err() {
                data.work.errors += 1;
            }
            return;
        }
        match app.cache.start_origin(&lease, app.clock.now()) {
            Ok(true) => {}
            Ok(false) => {
                data.work.skipped_retired += 1;
                data.work.in_system -= 1;
                return;
            }
            Err(_) => {
                data.work.errors += 1;
                data.work.in_system -= 1;
                return;
            }
        }
        let object = data.objects.get(lease.key()).cloned();
        data.work.active += 1;
        data.work.peak_active = data.work.peak_active.max(data.work.active);
        data.work.origin_calls += 1;
        data.work.origin_cost = data
            .work
            .origin_cost
            .saturating_add(u64::from(object.as_ref().map_or(1, |object| object.cost)));
        object
    };

    let response = tokio::time::timeout(left(), async {
        let Some(object) = object else {
            return Origin::Value {
                body: Body::Missing,
                version: Version::default(),
                cost: 1,
                freshness: Freshness {
                    fresh: 250,
                    revalidate: 0,
                    on_error: 0,
                },
            };
        };
        tokio::time::sleep(Duration::from_millis(object.delay_ms)).await;
        if !object.available {
            return Origin::Failed;
        }
        let freshness = if let Some(mut http) = object.http {
            http.evaluated_at_ms = app.clock.now();
            match evaluate(&http) {
                Ok(freshness) => freshness,
                Err(_) => return Origin::Bypass,
            }
        } else {
            object.freshness
        };
        if lease.conditional() == Some(object.version) {
            Origin::Unchanged {
                version: object.version,
                freshness,
                cost: object.cost,
            }
        } else {
            Origin::Value {
                body: object.body,
                version: object.version,
                freshness,
                cost: object.cost,
            }
        }
    })
    .await;
    if response.is_err() {
        let remaining = left();
        if !remaining.is_zero() {
            tokio::time::sleep(remaining).await;
        }
    }
    if let Ok(mut data) = runtime.data() {
        data.work.active -= 1;
        data.work.in_system -= 1;
        let now = app.clock.now();
        let result = match response {
            Ok(origin) if now < lease.deadline() => {
                data.work.origin_finished += 1;
                app.cache.complete(&lease, now, origin)
            }
            _ => {
                data.work.origin_deadline += 1;
                app.cache.cancel(&lease, now)
            }
        };
        match result {
            Ok(Completion::Stored | Completion::DiskOnly) => data.work.completed += 1,
            Ok(_) => {}
            Err(_) => {
                data.work.errors += 1;
                let _ = app.cache.complete(&lease, now, Origin::Failed);
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OriginInput {
    version: Version,
    body: Option<String>,
    freshness: Option<Freshness>,
    http: Option<HttpExchange>,
    cost: u32,
    delay_ms: u64,
    available: bool,
}

async fn set_origin(
    State(app): State<App>,
    RoutePath((tenant, key)): RoutePath<(String, String)>,
    headers: HeaderMap,
    Json(input): Json<OriginInput>,
) -> ApiResult<Json<serde_json::Value>> {
    app.authorize(&headers, None)?;
    let runtime = app.runtime(&tenant)?;
    let mut data = runtime.data()?;
    let config = app.cache.config()?;
    let valid_key =
        !key.is_empty() && key.len() <= config.max_key_bytes && !key.chars().any(char::is_control);
    if !valid_key
        || input.delay_ms > 60_000
        || input.cost == 0
        || input
            .body
            .as_ref()
            .is_some_and(|text| text.len() > config.max_payload_bytes)
    {
        return Err(Error::Origin("invalid key, delay, cost or payload bound").into());
    }
    let mut http = input.http;
    let freshness = match (input.freshness, &mut http) {
        (Some(freshness), None) => freshness,
        (None, Some(http)) if (http.status == 404) == input.body.is_none() => {
            http.evaluated_at_ms = app.clock.now();
            evaluate(http)?
        }
        _ => return Err(Error::Origin("supply one matching freshness or HTTP profile").into()),
    };
    if freshness.fresh == 0
        || freshness
            .fresh
            .saturating_add(freshness.revalidate.max(freshness.on_error))
            > config.max_lifetime_ms
    {
        return Err(Error::Origin("freshness is outside the configured bound").into());
    }
    let body = input
        .body
        .map_or(Body::Missing, |text| Body::Value(text.into_bytes().into()));
    let previous = data.objects.get(&key);
    if previous.is_some_and(|old| {
        input.version < old.version || (input.version == old.version && old.body != body)
    }) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "version_conflict",
            "The supplied revision conflicts with the modeled origin.".into(),
        ));
    }
    let current_bytes = previous.map_or(0, |old| old.body.len());
    let source_bytes = data.source_bytes - current_bytes + body.len();
    let byte_cap = (64 * 1024 * 1024 / config.tenants.len()).min(4 * 1024 * 1024);
    if source_bytes > byte_cap || (previous.is_none() && data.objects.len() >= 512) {
        return Err(ApiError(
            StatusCode::INSUFFICIENT_STORAGE,
            "origin_quota",
            "The modeled origin reached its bound.".into(),
        ));
    }
    let generation = if previous.is_none_or(|old| old.version != input.version) {
        Some(app.cache.purge(&tenant, &key, app.clock.now())?.generation)
    } else {
        None
    };
    data.objects.insert(
        key,
        ModeledObject {
            body,
            version: input.version,
            freshness,
            cost: input.cost,
            delay_ms: input.delay_ms,
            available: input.available,
            http,
        },
    );
    data.source_bytes = source_bytes;
    Ok(Json(
        serde_json::json!({"version":input.version,"purge_generation":generation}),
    ))
}

async fn purge_key(
    State(app): State<App>,
    RoutePath((tenant, key)): RoutePath<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<Json<Purge>> {
    app.authorize(&headers, None)?;
    let runtime = app.runtime(&tenant)?;
    let _gate = runtime.data()?;
    Ok(Json(app.cache.purge(&tenant, &key, app.clock.now())?))
}

async fn purge_tenant(
    State(app): State<App>,
    RoutePath(tenant): RoutePath<String>,
    headers: HeaderMap,
) -> ApiResult<Json<Purge>> {
    app.authorize(&headers, None)?;
    let runtime = app.runtime(&tenant)?;
    let _gate = runtime.data()?;
    Ok(Json(app.cache.purge_tenant(&tenant, app.clock.now())?))
}

#[derive(Serialize)]
struct Operations {
    at: Tick,
    tenant: String,
    queue_limit: usize,
    workers: usize,
    cache: Stats,
    work: Work,
    audit: Vec<Audit>,
    disk: Option<DiskStatus>,
}

async fn ops(
    State(app): State<App>,
    RoutePath(tenant): RoutePath<String>,
    headers: HeaderMap,
) -> ApiResult<Json<Operations>> {
    app.authorize(&headers, None)?;
    let runtime = app.runtime(&tenant)?;
    let gate = runtime.data()?;
    Ok(Json(Operations {
        at: app.clock.now(),
        cache: app.cache.stats(&tenant)?,
        work: gate.work.clone(),
        audit: app.cache.audit(&tenant)?,
        disk: if runtime.limits.disk_bytes != 0 {
            Some(app.cache.disk_status(&tenant)?)
        } else {
            None
        },
        queue_limit: runtime.limits.queue_limit,
        workers: runtime.limits.workers,
        tenant,
    }))
}

async fn reconcile(
    State(app): State<App>,
    RoutePath(tenant): RoutePath<String>,
    headers: HeaderMap,
) -> ApiResult<Json<serde_json::Value>> {
    app.authorize(&headers, None)?;
    let runtime = app.runtime(&tenant)?;
    let _gate = runtime.data()?;
    let now = app.clock.now();
    let ram = app.cache.collect(&tenant, now)?;
    let disk = if runtime.limits.disk_bytes != 0 {
        Some(app.cache.reconcile_disk(&tenant, now)?)
    } else {
        None
    };
    Ok(Json(serde_json::json!({"ram_collected":ram,"disk":disk})))
}

async fn config_read(State(app): State<App>, headers: HeaderMap) -> ApiResult<Json<Config>> {
    app.authorize(&headers, None)?;
    Ok(Json(app.cache.config()?))
}

async fn config_write(
    State(app): State<App>,
    headers: HeaderMap,
    Json(config): Json<Config>,
) -> ApiResult<Json<Config>> {
    app.authorize(&headers, None)?;
    app.cache.reload(config)?;
    Ok(Json(app.cache.config()?))
}

async fn http_profile(
    State(app): State<App>,
    headers: HeaderMap,
    Json(exchange): Json<HttpExchange>,
) -> ApiResult<Json<Freshness>> {
    app.authorize(&headers, None)?;
    Ok(Json(evaluate(&exchange)?))
}
