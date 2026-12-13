//! reverse proxy for the clickhouse http interface (what the official java/jdbc
//! clients, `clickhouse-client --http` and most drivers speak)
//!
//! every request is routed on its own: the credentials are taken from the request,
//! checked against the route table the same way the native proxy does, and the
//! request is streamed to the instance's control socket untouched apart from the
//! hop-by-hop headers, clickhouse authenticates it again on its end

use crate::{
    config::Config,
    instance::{DatabaseType, identifier::UserIdentifier, manager::DatabaseRouteManager},
    subsystems::status::{ConnectionGuard, SubsystemConnections},
    tls::{MaybeKtlsStream, ReloadableAcceptor},
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Request, Response, StatusCode,
    body::{Body, Frame, Incoming},
    header::{self, HeaderName, HeaderValue},
};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream, UnixStream},
};

mod auth;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type ProxyBody = UnsyncBoxBody<Bytes, BoxError>;

const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

const AUTHENTICATION_FAILED: (i32, &str) = (516, "AUTHENTICATION_FAILED");
const DATABASE_ACCESS_DENIED: (i32, &str) = (291, "DATABASE_ACCESS_DENIED");
const READONLY: (i32, &str) = (164, "READONLY");
const NETWORK_ERROR: (i32, &str) = (210, "NETWORK_ERROR");

/// headers that only describe the client <-> proxy hop (rfc 9110 section 7.6.1),
/// plus `expect`, which hyper already answered on the client side
const HOP_BY_HOP: [HeaderName; 9] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

enum Conn {
    Plain(TcpStream),
    Tls(MaybeKtlsStream),
}

pub async fn run(
    config: Arc<Config>,
    status: Arc<SubsystemConnections>,
    routes: Arc<DatabaseRouteManager>,
) -> anyhow::Result<()> {
    let tls = config.load().clickhouse_http.tls.clone();
    let acceptor = if tls.enabled {
        Some(crate::tls::build_acceptor(&tls, &[b"http/1.1"]).await?)
    } else {
        None
    };
    if let Some(acceptor) = &acceptor {
        let config = Arc::clone(&config);
        acceptor.spawn_reloader("clickhouse_http", move || {
            let config = config.load();
            (
                config.clickhouse_http.tls.cert.clone(),
                config.clickhouse_http.tls.key.clone(),
            )
        });
    }
    let bind = config.load().clickhouse_http.bind;

    let listener = TcpListener::bind(bind).await?;
    crate::net::apply_socket_congestion_control(&listener, &config);
    status.mark_running();
    tracing::info!(
        "clickhouse_http listening on {bind} (client TLS: {})",
        acceptor.as_ref().map_or("off", ReloadableAcceptor::mode)
    );

    crate::utils::accept_loop(&listener, "clickhouse_http", |tcp, peer| {
        let status = Arc::clone(&status);
        let routes = Arc::clone(&routes);
        let acceptor = acceptor.clone();
        async move { handle(tcp, status, routes, acceptor, peer).await }
    })
    .await
}

async fn handle(
    tcp: TcpStream,
    status: Arc<SubsystemConnections>,
    routes: Arc<DatabaseRouteManager>,
    acceptor: Option<ReloadableAcceptor>,
    peer: SocketAddr,
) -> io::Result<()> {
    match negotiate(tcp, &acceptor).await? {
        Conn::Plain(s) => {
            tracing::debug!(%peer, "connection (plain)");
            serve(s, status, routes, peer, false).await
        }
        Conn::Tls(s) => {
            tracing::debug!(%peer, "connection (tls)");
            serve(s, status, routes, peer, true).await
        }
    }
}

async fn negotiate(tcp: TcpStream, acceptor: &Option<ReloadableAcceptor>) -> io::Result<Conn> {
    let mut b = [0; 1];
    let n = crate::utils::handshake_step(tcp.peek(&mut b)).await?;
    match acceptor {
        Some(acc) if n == 1 && b[0] == 0x16 => Ok(Conn::Tls(
            crate::utils::handshake_step(acc.accept(tcp)).await?,
        )),
        _ => Ok(Conn::Plain(tcp)),
    }
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    client: S,
    status: Arc<SubsystemConnections>,
    routes: Arc<DatabaseRouteManager>,
    peer: SocketAddr,
    tls: bool,
) -> io::Result<()> {
    let service = hyper::service::service_fn(move |req| {
        let status = Arc::clone(&status);
        let routes = Arc::clone(&routes);
        async move { Ok::<_, Infallible>(proxy(req, &status, &routes, peer, tls).await) }
    });

    let result = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT)
        .keep_alive(true)
        .serve_connection(TokioIo::new(client), service)
        .await;

    match result {
        Ok(()) => tracing::debug!(%peer, "closed"),
        Err(err) => tracing::debug!(%peer, "closed: {err}"),
    }
    Ok(())
}

fn full(body: impl Into<Bytes>) -> ProxyBody {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

/// an error shaped like the ones clickhouse itself sends, the java client reads the
/// code from `X-ClickHouse-Exception-Code` and shows the body as the message
fn exception(status: StatusCode, (code, name): (i32, &str), message: &str) -> Response<ProxyBody> {
    let mut response = Response::new(full(format!(
        "Code: {code}. DB::Exception: {message}. ({name})\n"
    )));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=UTF-8"),
    );
    headers.insert(
        HeaderName::from_static("x-clickhouse-exception-code"),
        HeaderValue::from(code),
    );
    response
}

async fn proxy(
    req: Request<Incoming>,
    status: &Arc<SubsystemConnections>,
    routes: &DatabaseRouteManager,
    peer: SocketAddr,
    tls: bool,
) -> Response<ProxyBody> {
    // clickhouse answers /ping without credentials, load balancers and health checks
    // rely on that, so answer it here instead of requiring a user
    if req.uri().path() == "/ping" {
        return Response::new(full("Ok.\n"));
    }

    let query = auth::query_pairs(req.uri().query());

    let credentials = match auth::extract(req.headers(), &query) {
        Ok(credentials) => credentials,
        Err(err) => {
            tracing::debug!(%peer, "rejected auth: {err:?}");
            let message = match err {
                auth::AuthError::Ambiguous => {
                    "Authentication failed: credentials were given more than once or by more than one method"
                }
                auth::AuthError::Missing | auth::AuthError::Malformed => {
                    "Authentication failed: password is incorrect, or there is no user with such name"
                }
            };
            return exception(StatusCode::UNAUTHORIZED, AUTHENTICATION_FAILED, message);
        }
    };

    let user_id = credentials.user.parse::<UserIdentifier>().ok();
    let creds = user_id.and_then(|id| routes.find(DatabaseType::Clickhouse, &id));
    let (Some(user_id), Some(creds)) = (
        user_id,
        creds.filter(|c| {
            constant_time_eq::constant_time_eq(
                credentials.password.as_bytes(),
                c.password.as_bytes(),
            )
        }),
    ) else {
        tracing::debug!(%peer, user = %credentials.user, "rejected auth");
        return exception(
            StatusCode::UNAUTHORIZED,
            AUTHENTICATION_FAILED,
            &format!(
                "{}: Authentication failed: password is incorrect, or there is no user with such name",
                credentials.user
            ),
        );
    };

    let read_only = auth::is_read_only(req.method(), &query);
    match auth::check_locks(
        creds.instance.locked_state(),
        creds.instance.write_locked_state(),
        read_only,
    ) {
        auth::LockDecision::Allow => {}
        auth::LockDecision::Locked(state) => {
            tracing::debug!(%peer, instance = %creds.instance.uuid, state, "rejected: instance locked");
            return exception(
                StatusCode::FORBIDDEN,
                DATABASE_ACCESS_DENIED,
                "database is locked",
            );
        }
        auth::LockDecision::WriteLocked(state) => {
            tracing::debug!(%peer, instance = %creds.instance.uuid, state, "rejected: instance write locked");
            return exception(StatusCode::FORBIDDEN, READONLY, "database is write locked");
        }
    }

    let guard = status.connect(user_id, auth::database(req.headers(), &query));

    let socket = creds.instance.get_control_socket_path().await;
    let backend = match UnixStream::connect(&socket).await {
        Ok(backend) => backend,
        Err(err) => {
            tracing::debug!(%peer, instance = %creds.instance.uuid, "rejected: backend unreachable: {err}");
            return exception(
                StatusCode::SERVICE_UNAVAILABLE,
                NETWORK_ERROR,
                "database is offline",
            );
        }
    };
    let (mut sender, connection) = match hyper::client::conn::http1::handshake(TokioIo::new(
        backend,
    ))
    .await
    {
        Ok(handshake) => handshake,
        Err(err) => {
            tracing::debug!(%peer, instance = %creds.instance.uuid, "backend handshake failed: {err}");
            return exception(
                StatusCode::BAD_GATEWAY,
                NETWORK_ERROR,
                "database is unreachable",
            );
        }
    };
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            tracing::debug!("clickhouse_http backend connection: {err}");
        }
    });

    let req = backend_request(req, peer, tls);

    // a write lock taken mid request drops it, the same as the native proxy drops its
    // connections, read only requests cannot write so they are left to finish
    let write_locked: Option<Pin<Box<dyn Future<Output = ()> + Send>>> = (!read_only).then(|| {
        let instance = creds.instance.clone();
        Box::pin(async move { instance.write_locked().await }) as _
    });

    let response = match write_locked {
        Some(mut write_locked) => tokio::select! {
            response = sender.send_request(req) => response.map(|r| (r, Some(write_locked))),
            _ = &mut write_locked => {
                tracing::info!(%peer, "closed: instance write locked");
                return exception(StatusCode::FORBIDDEN, READONLY, "database is write locked");
            }
        },
        None => sender.send_request(req).await.map(|r| (r, None)),
    };
    let (response, write_locked) = match response {
        Ok(response) => response,
        Err(err) => {
            tracing::debug!(%peer, instance = %creds.instance.uuid, "backend request failed: {err}");
            return exception(
                StatusCode::BAD_GATEWAY,
                NETWORK_ERROR,
                "database closed the connection",
            );
        }
    };

    let (mut parts, body) = response.into_parts();
    strip_hop_by_hop(&mut parts.headers);
    Response::from_parts(
        parts,
        GuardedBody {
            inner: body,
            write_locked,
            _guard: guard,
        }
        .boxed_unsync(),
    )
}

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    // headers listed in `Connection` are hop-by-hop as well
    let listed: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    for name in listed.iter().chain(HOP_BY_HOP.iter()) {
        headers.remove(name);
    }
}

fn backend_request(req: Request<Incoming>, peer: SocketAddr, tls: bool) -> Request<Incoming> {
    let (mut parts, body) = req.into_parts();

    strip_hop_by_hop(&mut parts.headers);
    parts.headers.remove(header::EXPECT);

    // the backend is a unix socket, only the path and query matter
    if let Some(path_and_query) = parts.uri.path_and_query().cloned() {
        parts.uri = path_and_query.into();
    }
    if !parts.headers.contains_key(header::HOST) {
        parts
            .headers
            .insert(header::HOST, HeaderValue::from_static("localhost"));
    }

    let forwarded_for = match parts
        .headers
        .get(HeaderName::from_static("x-forwarded-for"))
        .and_then(|v| v.to_str().ok())
    {
        Some(previous) => format!("{previous}, {}", peer.ip()),
        None => peer.ip().to_string(),
    };
    if let Ok(value) = HeaderValue::from_str(&forwarded_for) {
        parts
            .headers
            .insert(HeaderName::from_static("x-forwarded-for"), value);
    }
    parts.headers.insert(
        HeaderName::from_static("x-forwarded-proto"),
        HeaderValue::from_static(if tls { "https" } else { "http" }),
    );

    parts.version = hyper::Version::HTTP_11;
    Request::from_parts(parts, body)
}

/// the backend's response body, streamed through as is, it holds the connection stat
/// until the response is done and ends early when a write lock is taken
struct GuardedBody {
    inner: Incoming,
    write_locked: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    _guard: ConnectionGuard,
}

impl Body for GuardedBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        if let Some(write_locked) = self.write_locked.as_mut()
            && write_locked.as_mut().poll(cx).is_ready()
        {
            self.write_locked = None;
            tracing::info!("closed: instance write locked");
            return Poll::Ready(Some(Err("database is write locked".into())));
        }

        Pin::new(&mut self.inner)
            .poll_frame(cx)
            .map_err(|err| Box::new(err) as BoxError)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_hop_by_hop_and_connection_listed_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, x-custom"),
        );
        headers.insert("keep-alive", HeaderValue::from_static("timeout=10"));
        headers.insert("x-custom", HeaderValue::from_static("1"));
        headers.insert(
            header::TRANSFER_ENCODING,
            HeaderValue::from_static("chunked"),
        );
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        headers.insert(auth::HEADER_USER, HeaderValue::from_static("u1234abcd_app"));

        strip_hop_by_hop(&mut headers);

        assert!(headers.get(header::CONNECTION).is_none());
        assert!(headers.get("keep-alive").is_none());
        assert!(headers.get("x-custom").is_none());
        assert!(headers.get(header::TRANSFER_ENCODING).is_none());
        assert!(headers.get(header::CONTENT_TYPE).is_some());
        assert!(headers.get(auth::HEADER_USER).is_some());
    }
}
