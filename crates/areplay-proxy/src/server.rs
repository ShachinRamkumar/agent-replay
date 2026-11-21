mod capture;
mod transport;

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use areplay_types::{FaultAction, FaultRule, HttpExchange, Step};
use http::{Request, Response, StatusCode};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::llm::rewrite_request_model;
use crate::redact::redact_url;

use self::capture::Capture;
use self::transport::{ProxyBody, Reply, Upstream};

/// Receives completed exchanges. Concurrent requests may finish out of step order.
pub trait ExchangeSink: Send + Sync + 'static {
    fn on_exchange(&self, step: Step, exchange: HttpExchange) -> Result<()>;
}

impl<T: ExchangeSink + ?Sized> ExchangeSink for Arc<T> {
    fn on_exchange(&self, step: Step, exchange: HttpExchange) -> Result<()> {
        (**self).on_exchange(step, exchange)
    }
}

/// In-memory sink for callers that do not need to persist a bundle.
#[derive(Clone, Default)]
pub struct VecExchangeSink {
    entries: Arc<Mutex<Vec<(Step, HttpExchange)>>>,
}

impl VecExchangeSink {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a snapshot in interception order.
    pub fn snapshot(&self) -> Vec<(Step, HttpExchange)> {
        let mut entries = self
            .entries
            .lock()
            .expect("exchange sink lock poisoned")
            .clone();
        entries.sort_by_key(|(step, _)| step.step_index);
        entries
    }
}

impl ExchangeSink for VecExchangeSink {
    fn on_exchange(&self, step: Step, exchange: HttpExchange) -> Result<()> {
        self.entries
            .lock()
            .map_err(|_| anyhow::anyhow!("exchange sink lock poisoned"))?
            .push((step, exchange));
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum ProxyMode {
    Record {
        upstream_base_url: String,
    },
    OfflineReplay {
        recorded: Vec<HttpExchange>,
        fast: bool,
        strict_fingerprint: bool,
    },
    CounterfactualFork {
        upstream_base_url: String,
        recorded: Vec<HttpExchange>,
        fork_at_step: u32,
        fast_prefix: bool,
        model_override: Option<String>,
        faults: Vec<FaultRule>,
    },
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub bind_addr: SocketAddr,
    pub mode: ProxyMode,
    pub faults: Vec<FaultRule>,
}

pub struct ProxyServer;

impl ProxyServer {
    /// Binds the listener before returning, including when configured with port zero.
    pub async fn start(config: ProxyConfig, sink: impl ExchangeSink) -> Result<RunningProxy> {
        let state = Arc::new(State::new(config.mode, config.faults, Arc::new(sink))?);
        let listener = TcpListener::bind(config.bind_addr)
            .await
            .with_context(|| format!("could not bind proxy to {}", config.bind_addr))?;
        let addr = listener.local_addr()?;
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run(listener, state, stopped));
        Ok(RunningProxy { addr, stop, task })
    }
}

pub struct RunningProxy {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<()>>,
}

impl RunningProxy {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Stops accepting connections and waits for active requests and captures to finish.
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task.await.context("proxy task failed")?
    }
}

type StreamTasks = Arc<Mutex<JoinSet<()>>>;

async fn run(
    listener: TcpListener,
    state: Arc<State>,
    mut stopped: oneshot::Receiver<()>,
) -> Result<()> {
    let (shutdown, _) = watch::channel(());
    let mut connections = JoinSet::new();
    let accept_result = loop {
        tokio::select! {
            biased;
            _ = &mut stopped => break Ok(()),
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    state.report_error(error.into());
                }
            }
            result = listener.accept() => match result {
                Ok((stream, _)) => {
                    connections.spawn(serve_connection(stream, state.clone(), shutdown.subscribe()));
                }
                Err(error) => break Err(error).context("proxy listener failed"),
            }
        }
    };
    drop(listener);
    shutdown.send_replace(());
    while let Some(result) = connections.join_next().await {
        if let Err(error) = result {
            state.report_error(error.into());
        }
    }
    accept_result?;
    match state
        .error
        .lock()
        .expect("proxy error lock poisoned")
        .take()
    {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

async fn serve_connection(stream: TcpStream, state: Arc<State>, mut shutdown: watch::Receiver<()>) {
    let streams = StreamTasks::default();
    {
        let request_state = state.clone();
        let request_streams = streams.clone();
        let service = service_fn(move |request| {
            handle_request(request, request_state.clone(), request_streams.clone())
        });
        let connection = http1::Builder::new()
            .auto_date_header(false)
            .serve_connection(TokioIo::new(stream), service);
        tokio::pin!(connection);
        let result = tokio::select! {
            result = &mut connection => result,
            _ = shutdown.changed() => {
                connection.as_mut().graceful_shutdown();
                connection.await
            }
        };
        if let Err(error) = result {
            tracing::debug!(%error, "proxy connection closed");
        }
    }

    let mut pending = std::mem::take(&mut *streams.lock().expect("stream task lock poisoned"));
    while let Some(result) = pending.join_next().await {
        if let Err(error) = result {
            state.report_error(error.into());
        }
    }
}

struct State {
    last_step: AtomicU32,
    mode: Mode,
    faults: Vec<FaultRule>,
    sink: Arc<dyn ExchangeSink>,
    error: Mutex<Option<anyhow::Error>>,
}

enum Mode {
    Record(Upstream),
    Offline {
        replay: Replay,
        fast: bool,
        strict: bool,
    },
    Fork {
        upstream: Upstream,
        replay: Replay,
        fork_at: u32,
        fast_prefix: bool,
        model_override: Option<String>,
    },
}

enum Destination<'a> {
    Live(&'a Upstream),
    Replay(&'a Replay, ReplayMatch, bool),
}

struct Route<'a> {
    destination: Destination<'a>,
    faults: &'a [FaultRule],
    model_override: Option<&'a str>,
}

impl State {
    fn new(
        mode: ProxyMode,
        mut faults: Vec<FaultRule>,
        sink: Arc<dyn ExchangeSink>,
    ) -> Result<Self> {
        let mode = match mode {
            ProxyMode::Record { upstream_base_url } => {
                Mode::Record(Upstream::new(&upstream_base_url)?)
            }
            ProxyMode::OfflineReplay {
                recorded,
                fast,
                strict_fingerprint,
            } => Mode::Offline {
                replay: Replay::new(recorded),
                fast,
                strict: strict_fingerprint,
            },
            ProxyMode::CounterfactualFork {
                upstream_base_url,
                recorded,
                fork_at_step,
                fast_prefix,
                model_override,
                faults: fork_faults,
            } => {
                if fork_at_step == 0 {
                    bail!("fork step must be at least 1");
                }
                faults.extend(fork_faults);
                Mode::Fork {
                    upstream: Upstream::new(&upstream_base_url)?,
                    replay: Replay::new(recorded),
                    fork_at: fork_at_step,
                    fast_prefix,
                    model_override,
                }
            }
        };
        for rule in &faults {
            if let FaultAction::HttpStatus { status, .. } = &rule.action
                && !(200..=599).contains(status)
            {
                bail!("fault HTTP status must be a final response (200 through 599)");
            }
        }
        Ok(Self {
            last_step: AtomicU32::new(0),
            mode,
            faults,
            sink,
            error: Mutex::new(None),
        })
    }

    fn next_step(&self) -> io::Result<u32> {
        let mut last = self.last_step.load(Ordering::Relaxed);
        loop {
            let next = last
                .checked_add(1)
                .ok_or_else(|| io::Error::other("proxy step counter exhausted"))?;
            match self.last_step.compare_exchange_weak(
                last,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(next),
                Err(current) => last = current,
            }
        }
    }

    fn route(&self, step: u32) -> Route<'_> {
        let mut route = Route {
            destination: match &self.mode {
                Mode::Record(upstream) | Mode::Fork { upstream, .. } => Destination::Live(upstream),
                Mode::Offline {
                    replay,
                    fast,
                    strict,
                } => {
                    let matching = if *strict {
                        ReplayMatch::Strict
                    } else {
                        ReplayMatch::Fingerprint
                    };
                    Destination::Replay(replay, matching, *fast)
                }
            },
            faults: &self.faults,
            model_override: None,
        };
        if let Mode::Fork {
            replay,
            fork_at,
            fast_prefix,
            model_override,
            ..
        } = &self.mode
        {
            if step < *fork_at {
                route.destination = Destination::Replay(replay, ReplayMatch::Step, *fast_prefix);
                route.faults = &[];
            } else {
                route.model_override = model_override.as_deref();
            }
        }
        route
    }

    fn report_error(&self, error: anyhow::Error) {
        tracing::error!(%error, "proxy capture failed");
        self.error
            .lock()
            .expect("proxy error lock poisoned")
            .get_or_insert(error);
    }

    async fn save(&self, mut capture: Capture) {
        capture.finish();
        let sink = self.sink.clone();
        let result =
            tokio::task::spawn_blocking(move || sink.on_exchange(capture.step, capture.exchange))
                .await
                .context("exchange sink task failed")
                .and_then(|result| result.context("exchange sink failed"));
        if let Err(error) = result {
            self.report_error(error);
        }
    }
}

async fn handle_request(
    request: Request<Incoming>,
    state: Arc<State>,
    streams: StreamTasks,
) -> io::Result<Response<ProxyBody>> {
    let step = state.next_step()?;
    let (parts, request_body) = request.into_parts();
    let mut capture = Capture::new(step, &parts);
    let reply = match request_body.collect().await {
        Ok(body) => {
            capture.set_request_body(body.to_bytes().to_vec());
            route_request(&mut capture, &parts, state.route(step)).await
        }
        Err(_) => Some(Reply::diagnostic(
            StatusCode::BAD_REQUEST,
            "request_body_error",
            "The proxy could not read the request body.",
        )),
    };
    match reply {
        Some(reply) => Ok(reply.respond(capture, state, streams).await),
        None => {
            state.save(capture).await;
            Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "connection dropped",
            ))
        }
    }
}

async fn route_request(
    capture: &mut Capture,
    parts: &http::request::Parts,
    route: Route<'_>,
) -> Option<Reply> {
    let mut recorded = None;
    let mut model_override = route.model_override;
    match route.destination {
        Destination::Live(upstream) => {
            capture.exchange.upstream_url = upstream.display_url(&capture.exchange.path_and_query);
        }
        Destination::Replay(replay, matching, _) => match replay.take(capture, matching) {
            Ok(exchange) => {
                capture.exchange.upstream_url = redact_url(&exchange.upstream_url);
                recorded = Some(exchange);
            }
            Err(failure) => return Some(failure.reply(capture)),
        },
    }

    for rule in route
        .faults
        .iter()
        .filter(|rule| rule.matches_step(capture.exchange.step_index))
    {
        if matches!(rule.action, FaultAction::ModelSwap { .. }) && recorded.is_some() {
            continue;
        }
        capture.step.injected_fault = Some(rule.raw_spec.clone());
        match &rule.action {
            FaultAction::ModelSwap { model } => model_override = Some(model),
            FaultAction::Latency { delay_ms } => {
                tokio::time::sleep(Duration::from_millis(*delay_ms)).await
            }
            FaultAction::Timeout { timeout_ms } => {
                tokio::time::sleep(Duration::from_millis(*timeout_ms)).await;
                return Some(Reply::diagnostic(
                    StatusCode::GATEWAY_TIMEOUT,
                    "injected_timeout",
                    "The proxy injected a timeout.",
                ));
            }
            FaultAction::DropConnection => {
                capture.step.is_error = true;
                capture.step.error_message =
                    Some("The proxy injected a connection drop.".to_owned());
                return None;
            }
            FaultAction::HttpStatus { status, body } => {
                capture.step.is_error = true;
                capture.step.error_message = Some("The proxy injected an HTTP status.".to_owned());
                return Some(Reply::injected_status(*status, body.as_deref()));
            }
        }
    }

    match route.destination {
        Destination::Replay(_, _, fast) => {
            let exchange = recorded.expect("matched replay exchange");
            if exchange.response_status == 0 {
                capture.step.is_error = true;
                capture.step.error_message =
                    Some("Replayed a recorded connection drop.".to_owned());
                return None;
            }
            Some(Reply::replay(exchange, fast))
        }
        Destination::Live(upstream) => {
            let body = match model_override {
                Some(model) => {
                    let body = rewrite_request_model(&capture.exchange.request_body, model);
                    capture.set_request_info(&body);
                    body
                }
                None => capture.exchange.request_body.clone(),
            };
            Some(
                upstream
                    .forward(parts, &capture.exchange.path_and_query, body)
                    .await,
            )
        }
    }
}

#[derive(Clone, Copy)]
enum ReplayMatch {
    Step,
    Strict,
    Fingerprint,
}

struct Replay(Mutex<Vec<Option<HttpExchange>>>);

impl Replay {
    fn new(mut recorded: Vec<HttpExchange>) -> Self {
        recorded.sort_by_key(|exchange| exchange.step_index);
        Self(Mutex::new(recorded.into_iter().map(Some).collect()))
    }

    fn take(
        &self,
        capture: &Capture,
        matching: ReplayMatch,
    ) -> Result<HttpExchange, ReplayFailure> {
        let mut entries = self.0.lock().expect("replay lock poisoned");
        let actual = &capture.exchange.request_fingerprint;
        let step = capture.exchange.step_index;
        let by_step = entries.iter().position(|entry| {
            entry
                .as_ref()
                .is_some_and(|exchange| exchange.step_index == step)
        });
        let index = match matching {
            ReplayMatch::Fingerprint => entries
                .iter()
                .position(|entry| {
                    entry
                        .as_ref()
                        .is_some_and(|exchange| &exchange.request_fingerprint == actual)
                })
                .or(by_step),
            ReplayMatch::Step | ReplayMatch::Strict => by_step,
        }
        .ok_or(ReplayFailure::Exhausted)?;
        if matches!(matching, ReplayMatch::Strict) {
            let expected = &entries[index]
                .as_ref()
                .expect("matched replay exchange")
                .request_fingerprint;
            if expected != actual {
                return Err(ReplayFailure::Mismatch(expected.clone()));
            }
        }
        Ok(entries[index].take().expect("matched replay exchange"))
    }
}

enum ReplayFailure {
    Exhausted,
    Mismatch(String),
}

impl ReplayFailure {
    fn reply(self, capture: &Capture) -> Reply {
        let step = capture.exchange.step_index;
        match self {
            Self::Exhausted => Reply::json(
                StatusCode::BAD_GATEWAY,
                json!({
                    "error": "replay_exhausted",
                    "message": format!("No unused recorded exchange matches replay step {step}."),
                    "step_index": step,
                }),
            ),
            Self::Mismatch(expected) => Reply::json(
                StatusCode::CONFLICT,
                json!({
                    "error": "request_fingerprint_mismatch",
                    "message": format!("Request fingerprint does not match recorded replay step {step}."),
                    "step_index": step,
                    "expected_fingerprint": expected,
                    "actual_fingerprint": capture.exchange.request_fingerprint,
                }),
            ),
        }
    }
}
