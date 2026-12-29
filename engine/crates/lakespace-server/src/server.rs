//! The two listeners: the public origin and the private health check.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::routing::{any, get};
use axum::serve::ListenerExt;
use tokio::net::{TcpListener, TcpStream};

use crate::proxy::{Proxy, handle};

/// The public origin: every method and path goes through [`handle`].
pub fn public_router(proxy: Arc<Proxy>) -> Router {
    Router::new()
        .route("/", any(handle))
        .route("/{*path}", any(handle))
        .with_state(proxy)
}

/// `GET /healthz` on the private listener; nothing else.
pub fn health_router() -> Router {
    Router::new().route("/healthz", get(|| async { "ok\n" }))
}

/// Turns Nagle's algorithm off on an accepted connection. A proxied response
/// leaves as its head and then its body: with Nagle on, the body waits for
/// the ACK of the head, which the client delays (about 40 ms), so a fast
/// application behind the proxy was held to a fraction of its rate. If the
/// option cannot be set the connection still works, only slower.
fn no_delay(tcp: &mut TcpStream) {
    if let Err(error) = tcp.set_nodelay(true) {
        log::debug!("TCP_NODELAY on an accepted connection: {error}");
    }
}

/// Serves `router` on `listener` until `shutdown` completes, then stops
/// accepting and waits for open requests.
pub async fn serve(
    listener: TcpListener,
    router: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(
        listener.tap_io(no_delay),
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown)
    .await
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn an_accepted_connection_sends_small_writes_at_once() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = tokio::spawn(tokio::net::TcpStream::connect(address));
        let (mut accepted, _) = listener.accept().await.unwrap();
        assert!(
            !accepted.nodelay().unwrap(),
            "the platform default is Nagle on"
        );
        super::no_delay(&mut accepted);
        assert!(accepted.nodelay().unwrap());
        drop(client.await.unwrap().unwrap());
    }
}
