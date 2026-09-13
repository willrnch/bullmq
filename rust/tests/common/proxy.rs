//! A minimal TCP proxy for simulating Redis connection loss in tests.
//!
//! Sits between a client and a real Redis instance. `cut()` severs every
//! connection currently proxied and refuses new ones until `restore()` is
//! called, so a `ConnectionManager` pointed at the proxy observes the same
//! failure shape (reset/refused connection) as a real network blip or a
//! Redis restart.

use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::broadcast,
    task::JoinHandle,
};

// Only used by tests/reconnect_test.rs; other integration test binaries also
// pull in `mod common` but don't exercise the proxy, hence `allow(dead_code)`
// throughout (same reasoning as `test_connection`/`cleanup_queue` above).
#[allow(dead_code)]
pub struct ReconnectProxy {
    addr: SocketAddr,
    up: Arc<AtomicBool>,
    cut_tx: broadcast::Sender<()>,
    accept_task: JoinHandle<()>,
}

#[allow(dead_code)]
impl ReconnectProxy {
    /// Start a proxy on an OS-assigned local port, forwarding to `target`.
    pub async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind proxy listener");
        let addr = listener.local_addr().expect("proxy local addr");

        let up = Arc::new(AtomicBool::new(true));
        let (cut_tx, _) = broadcast::channel::<()>(16);

        let up_clone = up.clone();
        let cut_tx_clone = cut_tx.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((inbound, _)) = listener.accept().await else {
                    continue;
                };

                // While cut, refuse (immediately close) every new connection
                // attempt rather than accepting and forwarding it.
                if !up_clone.load(Ordering::SeqCst) {
                    drop(inbound);
                    continue;
                }

                let mut kill_rx = cut_tx_clone.subscribe();
                tokio::spawn(async move {
                    let Ok(outbound) = TcpStream::connect(target).await else {
                        return;
                    };
                    let mut inbound = inbound;
                    let mut outbound = outbound;
                    tokio::select! {
                        _ = copy_bidirectional(&mut inbound, &mut outbound) => {}
                        // Dropping both streams here closes both sockets,
                        // so the client sees the connection die immediately.
                        _ = kill_rx.recv() => {}
                    }
                });
            }
        });

        Self {
            addr,
            up,
            cut_tx,
            accept_task,
        }
    }

    /// Local address the proxy listens on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// A `redis://` URL pointing at this proxy.
    pub fn url(&self) -> String {
        format!("redis://{}", self.addr)
    }

    /// Sever every connection currently proxied and refuse new ones until
    /// [`restore`](Self::restore) is called.
    pub fn cut(&self) {
        self.up.store(false, Ordering::SeqCst);
        let _ = self.cut_tx.send(());
    }

    /// Resume accepting and forwarding connections.
    pub fn restore(&self) {
        self.up.store(true, Ordering::SeqCst);
    }
}

impl Drop for ReconnectProxy {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}
