//! The account API (`/account/v1`, PRD P2): v1's paths and field names for what sn46-web needs —
//! customers, keys, deposits once per reference, balances, usage per day and per request, and the
//! credit history. Behind its own bearer token, compared in constant time; on loopback or behind
//! HAProxy. One public read without the token: `/public/v1/miners`, per-miner aggregates. One
//! write behind its own token: `/account/v1/gamma/credit`, control's gamma crediter (ADR 0030).

use std::convert::Infallible;
use std::sync::Arc;

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use sn46_types::ids::{Block, CustomerId, Hotkey, KeyId, Netuid, UnixMillis};
use tokio::net::TcpListener;

use crate::account::{Billing, Deposit, DepositKind, Deposited, Label, NewCustomer, PotView};
use crate::gamma::{GAMMA_PAGE_MAX, GammaPage};
use crate::miners::MinerBook;
use crate::reads::{CreditView, KeyView, RequestCursor, RequestView};
use crate::{Ledger, LedgerError};

/// Largest request body.
pub const BODY_BYTES_MAX: usize = 64 * 1024;
/// Most connections served at once.
pub const CONNECTIONS_MAX: usize = 256;
/// Requests in a page when the caller names no limit.
pub const REQUESTS_PAGE_DEFAULT: u32 = 50;
/// Credit entries in a page when the caller names no limit.
pub const CREDITS_PAGE_DEFAULT: u32 = 50;
/// How long the public miners page is served from memory before the book is read forward.
pub const MINERS_FRESH_MILLIS: i64 = 30_000;
/// Longest query string read.
const QUERY_BYTES_MAX: usize = 512;

type Reply = Response<Full<Bytes>>;

/// One request below `/account/v1/customers/{id}`.
struct Call<'a> {
    method: &'a Method,
    customer: CustomerId,
    rest: &'a [&'a str],
    body: &'a Bytes,
    query: &'a str,
}

/// The gamma crediter's access: a token of its own that opens `/account/v1/gamma/credit` and
/// nothing else, for one netuid and service hotkey (ADR 0030).
#[derive(Clone)]
pub struct GammaAccess {
    pub token: String,
    pub netuid: Netuid,
    pub service: Hotkey,
}

impl std::fmt::Debug for GammaAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the token.
        f.debug_struct("GammaAccess").field("netuid", &self.netuid).finish_non_exhaustive()
    }
}

struct Api {
    ledger: Ledger,
    token: Vec<u8>,
    gamma: Option<GammaAccess>,
    body_timeout: std::time::Duration,
    /// The miners book and its last rendering (time, body); one refresh at a time.
    miners: tokio::sync::Mutex<(MinerBook, Option<(i64, Bytes)>)>,
}

fn now() -> UnixMillis {
    let since =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    UnixMillis::new(u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
}

fn reply(status: StatusCode, body: &Value) -> Reply {
    let mut out = Response::new(Full::new(Bytes::from(body.to_string())));
    *out.status_mut() = status;
    out.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    out
}

fn detail(status: StatusCode, text: &str) -> Reply {
    reply(status, &json!({ "detail": text }))
}

fn failure(error: &LedgerError) -> Reply {
    match error {
        LedgerError::NotFound(what) => detail(StatusCode::NOT_FOUND, &format!("{what} not found")),
        LedgerError::NotYours(what) => detail(StatusCode::CONFLICT, &format!("{what} conflicts")),
        LedgerError::Range(what) => {
            detail(StatusCode::UNPROCESSABLE_ENTITY, &format!("invalid {what}"))
        }
        LedgerError::Insufficient => detail(StatusCode::CONFLICT, "insufficient balance"),
        _ => detail(StatusCode::SERVICE_UNAVAILABLE, "ledger unavailable"),
    }
}

/// How long a client may take (Codex pass 2, 6): a connection that sends nothing, or never
/// finishes its request, does not hold one of the `CONNECTIONS_MAX` places for long.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// To send a request's headers.
    pub header_timeout: std::time::Duration,
    /// To send a request's body.
    pub body_timeout: std::time::Duration,
    /// For one connection, however many requests it carries.
    pub connection_max: std::time::Duration,
}

impl Limits {
    pub const DEFAULT: Self = Self {
        header_timeout: std::time::Duration::from_secs(10),
        body_timeout: std::time::Duration::from_secs(10),
        connection_max: std::time::Duration::from_secs(120),
    };
}

/// Serves the account API on `listener` with the default limits until the task is dropped.
pub async fn serve(ledger: Ledger, listener: TcpListener, token: String) -> std::io::Result<()> {
    serve_with(ledger, listener, token, Limits::DEFAULT).await
}

/// Serves the account API on `listener` with `limits` until the task is dropped.
pub async fn serve_with(
    ledger: Ledger,
    listener: TcpListener,
    token: String,
    limits: Limits,
) -> std::io::Result<()> {
    serve_all(ledger, listener, token, limits, None).await
}

/// As `serve_with`, with the gamma crediter's route open to `gamma` when given.
pub async fn serve_all(
    ledger: Ledger,
    listener: TcpListener,
    token: String,
    limits: Limits,
    gamma: Option<GammaAccess>,
) -> std::io::Result<()> {
    debug_assert!(token.len() >= 32, "an API token of at least 32 characters");
    debug_assert!(gamma.as_ref().is_none_or(|g| g.token.len() >= 32 && g.token != token));
    let api = Arc::new(Api {
        ledger,
        token: token.into_bytes(),
        gamma,
        body_timeout: limits.body_timeout,
        miners: tokio::sync::Mutex::new((MinerBook::new(), None)),
    });
    let gate = Arc::new(tokio::sync::Semaphore::new(CONNECTIONS_MAX));
    loop {
        let (stream, _) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let Ok(permit) = gate.clone().acquire_owned().await else { return Ok(()) };
        let api = api.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| {
                let api = api.clone();
                async move { Ok::<_, Infallible>(api.handle(req).await) }
            });
            let io = hyper_util::rt::TokioIo::new(stream);
            let connection = hyper::server::conn::http1::Builder::new()
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(limits.header_timeout)
                .serve_connection(io, service);
            let _ = tokio::time::timeout(limits.connection_max, connection).await;
            drop(permit);
        });
    }
}

impl Api {
    fn authorised(&self, req: &Request<Incoming>) -> bool {
        bearer_is(req, &self.token)
    }

    async fn handle(&self, req: Request<Incoming>) -> Reply {
        if req.uri().path() == "/public/v1/miners" {
            return if req.method() == Method::GET {
                self.miners().await
            } else {
                detail(StatusCode::METHOD_NOT_ALLOWED, "method")
            };
        }
        if req.uri().path() == "/account/v1/gamma/credit" {
            return self.gamma_credit(req).await;
        }
        if !self.authorised(&req) {
            return detail(StatusCode::UNAUTHORIZED, "unauthorized");
        }
        let method = req.method().clone();
        let path = req.uri().path().to_string();
        let query = req.uri().query().unwrap_or("").to_string();
        if query.len() > QUERY_BYTES_MAX {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "query too long");
        }
        let Some(rest) = path.strip_prefix("/account/v1/customers") else {
            return detail(StatusCode::NOT_FOUND, "no such route");
        };
        let parts: Vec<&str> = rest.split('/').filter(|p| !p.is_empty()).collect();
        let reading = Limited::new(req.into_body(), BODY_BYTES_MAX).collect();
        let body = match tokio::time::timeout(self.body_timeout, reading).await {
            Ok(Ok(body)) => body.to_bytes(),
            Ok(Err(_)) => return detail(StatusCode::PAYLOAD_TOO_LARGE, "body too large"),
            Err(_) => return detail(StatusCode::REQUEST_TIMEOUT, "body too slow"),
        };
        if parts.is_empty() {
            return if method == Method::POST {
                self.create(&body).await
            } else {
                detail(StatusCode::METHOD_NOT_ALLOWED, "method")
            };
        }
        let Some(customer) =
            parts.first().and_then(|id| id.parse::<u64>().ok()).map(CustomerId::new)
        else {
            return detail(StatusCode::NOT_FOUND, "no such customer");
        };
        let rest = parts.get(1..).unwrap_or_default();
        self.route(Call { method: &method, customer, rest, body: &body, query: &query }).await
    }

    async fn route(&self, call: Call<'_>) -> Reply {
        let Call { method, customer, rest, body, query } = call;
        match (method, rest) {
            (&Method::GET, [] | ["credit"]) => self.pots(customer).await,
            (&Method::GET, ["keys"]) => self.keys(customer).await,
            (&Method::GET, ["requests"]) => self.requests(customer, query).await,
            (&Method::GET, ["credit", "history"]) => self.credits(customer, query).await,
            (&Method::POST, ["keys"]) => match self.ledger.issue_key(customer, now()).await {
                Ok((key_id, key)) => reply(
                    StatusCode::CREATED,
                    &json!({ "key_id": key_id.get().to_string(), "key": key }),
                ),
                Err(e) => failure(&e),
            },
            (&Method::POST, ["keys", "import"]) => self.import(customer, body).await,
            (&Method::DELETE, ["keys", key]) => {
                let Ok(key) = key.parse::<u64>() else {
                    return detail(StatusCode::NOT_FOUND, "no such key");
                };
                match self.ledger.revoke_key(customer, KeyId::new(key), now()).await {
                    Ok(()) => reply(StatusCode::OK, &json!({ "revoked": true })),
                    Err(e) => failure(&e),
                }
            }
            (&Method::POST, ["credit"]) => self.credit(customer, body).await,
            (&Method::GET, ["usage"]) => self.usage(customer, query).await,
            _ => detail(StatusCode::NOT_FOUND, "no such route"),
        }
    }

    async fn create(&self, body: &Bytes) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Asked {
            billing: String,
            label: Option<u16>,
            ceiling_per_day_units: Option<String>,
        }
        let Ok(asked) = serde_json::from_slice::<Asked>(body) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid customer");
        };
        let Some(billing) = Billing::parse(&asked.billing) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid billing");
        };
        let ceiling = match asked.ceiling_per_day_units.map(|c| c.parse::<u64>()) {
            None => None,
            Some(Ok(c)) => Some(c),
            Some(Err(_)) => return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid ceiling"),
        };
        let label = asked.label.map_or(Label::Next, Label::Given);
        let new = NewCustomer { billing, label, ceiling_per_day: ceiling, now: now() };
        match self.ledger.create_customer(new).await {
            Ok((id, label)) => reply(
                StatusCode::CREATED,
                &json!({ "customer_id": id.get().to_string(), "label": label }),
            ),
            Err(e) => failure(&e),
        }
    }

    async fn import(&self, customer: CustomerId, body: &Bytes) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Asked {
            key: String,
        }
        let Ok(asked) = serde_json::from_slice::<Asked>(body) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid key");
        };
        if !(16..=256).contains(&asked.key.len()) {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid key");
        }
        match self.ledger.import_key(customer, &asked.key, now()).await {
            Ok(key_id) => {
                reply(StatusCode::CREATED, &json!({ "key_id": key_id.get().to_string() }))
            }
            Err(LedgerError::Db(diesel::result::Error::DatabaseError(
                diesel::result::DatabaseErrorKind::UniqueViolation,
                _,
            ))) => detail(StatusCode::CONFLICT, "key already imported"),
            Err(e) => failure(&e),
        }
    }

    /// One page of a gamma scan, from control's crediter only (its token, its netuid and service).
    async fn gamma_credit(&self, req: Request<Incoming>) -> Reply {
        let Some(access) = &self.gamma else {
            return detail(StatusCode::NOT_FOUND, "no such route");
        };
        if !bearer_is(&req, access.token.as_bytes()) {
            return detail(StatusCode::UNAUTHORIZED, "unauthorized");
        }
        if req.method() != Method::POST {
            return detail(StatusCode::METHOD_NOT_ALLOWED, "method");
        }
        let reading = Limited::new(req.into_body(), BODY_BYTES_MAX).collect();
        let body = match tokio::time::timeout(self.body_timeout, reading).await {
            Ok(Ok(body)) => body.to_bytes(),
            Ok(Err(_)) => return detail(StatusCode::PAYLOAD_TOO_LARGE, "body too large"),
            Err(_) => return detail(StatusCode::REQUEST_TIMEOUT, "body too slow"),
        };
        let Some(page) = gamma_page(&body, now()) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid gamma page");
        };
        if page.netuid != access.netuid || page.service != access.service {
            return detail(StatusCode::FORBIDDEN, "another netuid or service");
        }
        match self.ledger.credit_gamma(&page).await {
            Ok(done) => reply(
                StatusCode::OK,
                &json!({
                    "credited_hotkeys": done.hotkeys,
                    "credited_units": done.units.to_string(),
                }),
            ),
            Err(e) => failure(&e),
        }
    }

    async fn credit(&self, customer: CustomerId, body: &Bytes) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Asked {
            kind: String,
            /// A decimal string of units (10^-10 USD), as in v1: JSON numbers lose precision.
            amount_units: String,
            reference: String,
        }
        let Ok(asked) = serde_json::from_slice::<Asked>(body) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid credit");
        };
        let (Some(kind), Ok(amount)) =
            (DepositKind::parse(&asked.kind), asked.amount_units.parse::<i64>())
        else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid credit");
        };
        // Gamma credit comes only from the chain, through the crediter's route.
        if kind == DepositKind::Gamma {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid credit");
        }
        let d = Deposit { customer, kind, amount, reference: asked.reference, at: now() };
        match self.ledger.deposit(d).await {
            Ok(Deposited::Recorded) => reply(StatusCode::CREATED, &json!({ "repeated": false })),
            Ok(Deposited::Repeated) => reply(StatusCode::OK, &json!({ "repeated": true })),
            Err(e) => failure(&e),
        }
    }

    async fn pots(&self, customer: CustomerId) -> Reply {
        match self.ledger.pots(customer, now()).await {
            Ok(pots) if pots.is_empty() => detail(StatusCode::NOT_FOUND, "no such customer"),
            Ok(pots) => reply(
                StatusCode::OK,
                &json!({
                    "customer_id": customer.get().to_string(),
                    "pots": pots.iter().map(pot_json).collect::<Vec<_>>(),
                }),
            ),
            Err(e) => failure(&e),
        }
    }

    async fn usage(&self, customer: CustomerId, query: &str) -> Reply {
        let get = |name: &str| param(query, name).and_then(|v| v.parse::<i64>().ok());
        let (Some(from), Some(days)) = (get("from_day"), get("days")) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "from_day and days are required");
        };
        let Ok(days) = u32::try_from(days) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid days");
        };
        match self.ledger.usage(customer, from, days).await {
            Ok(rows) => reply(
                StatusCode::OK,
                &json!({ "days": rows.iter().map(|d| json!({
                "day": d.day, "requests": d.requests,
                "charged_units": d.charged.to_string(), "collected_units": d.collected.to_string(),
            })).collect::<Vec<_>>() }),
            ),
            Err(e) => failure(&e),
        }
    }
}

fn bearer_is(req: &Request<Incoming>, token: &[u8]) -> bool {
    let Some(given) = req.headers().get(hyper::header::AUTHORIZATION).and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(given) = given.strip_prefix("Bearer ") else { return false };
    aws_lc_rs::constant_time::verify_slices_are_equal(given.as_bytes(), token).is_ok()
}

/// A gamma page as control posts it: numbers as decimal strings (JSON numbers lose precision),
/// hotkeys as ss58, at most `GAMMA_PAGE_MAX` totals.
fn gamma_page(body: &Bytes, at: UnixMillis) -> Option<GammaPage> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Asked {
        netuid: u16,
        service: String,
        counter: String,
        block: String,
        last: bool,
        totals: Vec<(String, String)>,
    }
    let asked = serde_json::from_slice::<Asked>(body).ok()?;
    if asked.totals.len() > GAMMA_PAGE_MAX {
        return None;
    }
    let totals = asked
        .totals
        .iter()
        .map(|(hotkey, total)| Some((hotkey.parse::<Hotkey>().ok()?, total.parse::<u64>().ok()?)))
        .collect::<Option<Vec<_>>>()?;
    Some(GammaPage {
        netuid: Netuid::new(asked.netuid),
        service: asked.service.parse().ok()?,
        counter: asked.counter.parse().ok()?,
        block: Block::new(asked.block.parse().ok()?),
        totals,
        last: asked.last,
        at,
    })
}

fn pot_json(p: &PotView) -> Value {
    json!({
        "pot": format!("{:?}", p.funding).to_lowercase(),
        "cash_units": p.cash.to_string(),
        "leased_units": p.leased.to_string(),
        "held_units": p.held_direct.to_string(),
        "free_units": p.free.to_string(),
        "ceiling_per_day_units": p.ceiling_per_day.map(|c| c.to_string()),
    })
}

/// The value of `name` in a query string, as sent (the values read here are plain numbers).
fn param<'q>(query: &'q str, name: &str) -> Option<&'q str> {
    query.split('&').find_map(|kv| kv.strip_prefix(name)?.strip_prefix('='))
}

/// A number parameter: `fallback` when absent, `None` when present but not a number.
fn number<T: std::str::FromStr>(query: &str, name: &str, fallback: T) -> Option<T> {
    match param(query, name) {
        None => Some(fallback),
        Some(v) => v.parse().ok(),
    }
}

/// `<at_ms>.<ledger_seq>`, the `next` of the page before.
fn cursor_of(text: &str) -> Option<RequestCursor> {
    let (at_ms, ledger_seq) = text.split_once('.')?;
    Some(RequestCursor { at_ms: at_ms.parse().ok()?, ledger_seq: ledger_seq.parse().ok()? })
}

fn key_json(k: &KeyView) -> Value {
    json!({
        "key_id": k.key.get().to_string(),
        "created_at_ms": k.created_ms,
        "revoked_at_ms": k.revoked_ms,
        "fingerprint": k.fingerprint,
    })
}

fn request_json(r: &RequestView) -> Value {
    json!({
        "request_id": r.request.to_string(),
        "attempt": r.attempt,
        "at_ms": r.cursor.at_ms,
        "key_id": r.key.get().to_string(),
        "provider": r.provider.map(sn46_types::ids::Provider::as_str),
        "prompt_tokens": r.tokens.prompt(),
        "cached_tokens": r.tokens.cached(),
        "completion_tokens": r.tokens.completion(),
        "status": r.status,
        "charged_units": r.charged.to_string(),
        "refunded_units": r.refunded.to_string(),
    })
}

fn credit_json(c: &CreditView) -> Value {
    json!({
        "id": c.id.to_string(),
        "kind": c.kind,
        "pot": sn46_types::money::Funding::from_code(u8::try_from(c.pot).unwrap_or(0))
            .map(|f| format!("{f:?}").to_lowercase()),
        "amount_units": c.amount.to_string(),
        "reference": c.reference,
        "at_ms": c.at_ms,
    })
}

impl Api {
    /// A 404 for an unknown customer, so a list of one is never mistaken for an empty one.
    async fn known(&self, customer: CustomerId) -> Option<Reply> {
        match self.ledger.customer_exists(customer).await {
            Ok(true) => None,
            Ok(false) => Some(detail(StatusCode::NOT_FOUND, "no such customer")),
            Err(e) => Some(failure(&e)),
        }
    }

    async fn keys(&self, customer: CustomerId) -> Reply {
        if let Some(missing) = self.known(customer).await {
            return missing;
        }
        match self.ledger.keys(customer).await {
            Ok(keys) => reply(
                StatusCode::OK,
                &json!({ "keys": keys.iter().map(key_json).collect::<Vec<_>>() }),
            ),
            Err(e) => failure(&e),
        }
    }

    async fn requests(&self, customer: CustomerId, query: &str) -> Reply {
        let (Some(from_ms), Some(limit)) =
            (number(query, "from_ms", 0_i64), number(query, "limit", REQUESTS_PAGE_DEFAULT))
        else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid from_ms or limit");
        };
        let before = match param(query, "before").map(cursor_of) {
            None => None,
            Some(Some(cursor)) => Some(cursor),
            Some(None) => return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid before"),
        };
        if let Some(missing) = self.known(customer).await {
            return missing;
        }
        match self.ledger.requests(customer, from_ms, before, limit).await {
            Ok(page) => {
                let full = u32::try_from(page.len()).unwrap_or(u32::MAX) >= limit;
                let next = page
                    .last()
                    .filter(|_| full)
                    .map(|r| format!("{}.{}", r.cursor.at_ms, r.cursor.ledger_seq));
                reply(
                    StatusCode::OK,
                    &json!({
                        "requests": page.iter().map(request_json).collect::<Vec<_>>(),
                        "next": next,
                    }),
                )
            }
            Err(e) => failure(&e),
        }
    }

    async fn credits(&self, customer: CustomerId, query: &str) -> Reply {
        let limit = number(query, "limit", CREDITS_PAGE_DEFAULT);
        let before = match param(query, "before") {
            None => Some(None),
            Some(v) => v.parse::<i64>().ok().map(Some),
        };
        let (Some(limit), Some(before)) = (limit, before) else {
            return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid limit or before");
        };
        if let Some(missing) = self.known(customer).await {
            return missing;
        }
        match self.ledger.credits(customer, before, limit).await {
            Ok(page) => {
                let full = u32::try_from(page.len()).unwrap_or(u32::MAX) >= limit;
                let next = page.last().filter(|_| full).map(|c| c.id.to_string());
                reply(
                    StatusCode::OK,
                    &json!({
                        "credits": page.iter().map(credit_json).collect::<Vec<_>>(),
                        "next": next,
                    }),
                )
            }
            Err(e) => failure(&e),
        }
    }

    /// The public miners page: from memory while fresh, else the book read forward first. When
    /// the read fails, the last page is served if there is one.
    async fn miners(&self) -> Reply {
        let now_ms = i64::try_from(now().get()).unwrap_or(i64::MAX);
        let mut guard = self.miners.lock().await;
        let (book, rendered) = &mut *guard;
        let fresh = rendered
            .as_ref()
            .filter(|(at, _)| now_ms.saturating_sub(*at) < MINERS_FRESH_MILLIS)
            .map(|(_, body)| body.clone());
        let body = match fresh {
            Some(body) => body,
            None => match book.refresh(&self.ledger, now_ms).await {
                Ok(()) => {
                    let body = Bytes::from(book.json(now_ms).to_string());
                    *rendered = Some((now_ms, body.clone()));
                    body
                }
                Err(e) => match rendered.as_ref() {
                    Some((_, body)) => body.clone(),
                    None => return failure(&e),
                },
            },
        };
        let mut out = Response::new(Full::new(body));
        out.headers_mut().insert(
            hyper::header::CONTENT_TYPE,
            hyper::header::HeaderValue::from_static("application/json"),
        );
        out.headers_mut().insert(
            hyper::header::CACHE_CONTROL,
            hyper::header::HeaderValue::from_static("public, max-age=30"),
        );
        out
    }
}
