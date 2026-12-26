//! In-process TCP fault proxy between a client under test and a broker.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

#[derive(Default)]
struct Faults {
    latency_ms: AtomicU64,
    stalled: AtomicBool,
    /// 0 = no slicing. Towards the broker / towards the client.
    slice_up: AtomicUsize,
    slice_down: AtomicUsize,
    refusing: AtomicBool,
    /// Bumped by `reset_all`; connections from an older epoch abort.
    epoch: AtomicU64,
    reset: Notify,
    accepted: AtomicUsize,
    /// The proxy was dropped: a connection accepted meanwhile is reset, not forwarded.
    stopped: AtomicBool,
}

/// TCP proxy between a client and a broker that injects network faults on demand.
///
/// Faults are switched at runtime, so a test can inject them at a precise point (mid-burst,
/// while a publish waits for its ack) instead of on a timer:
///
/// - [`Self::set_latency`]: delay every forwarded chunk (both directions).
/// - [`Self::set_stalled`]: stop forwarding without closing, a silent dead link.
/// - [`Self::set_slice`]: forward in writes of at most `n` bytes, so MQTT packets arrive split
///   at arbitrary byte boundaries.
/// - [`Self::reset_all`]: abort every open connection with an RST.
/// - [`Self::set_refusing`]: accept and immediately drop new connections.
///
/// Point the client at [`Self::url`] instead of the broker. Dropping the proxy stops it and
/// resets its connections.
///
/// # Examples
///
/// ```no_run
/// use mqtt_glide::testing::{FaultProxy, TestBroker};
///
/// # async fn demo() -> std::io::Result<()> {
/// let broker = TestBroker::start().await?;
/// let proxy = FaultProxy::start(([127, 0, 0, 1], broker.port()).into()).await?;
/// // ... connect a client to `proxy.url()`, then:
/// proxy.reset_all(); // the client sees a connection reset and reconnects
/// # Ok(())
/// # }
/// ```
pub struct FaultProxy {
    port: u16,
    faults: Arc<Faults>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl FaultProxy {
    /// Listens on an ephemeral port on `127.0.0.1` and forwards every connection to `upstream`.
    pub async fn start(upstream: SocketAddr) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let faults = Arc::new(Faults::default());
        let accept_faults = Arc::clone(&faults);
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    return;
                };
                accept_faults.accepted.fetch_add(1, Ordering::SeqCst);
                if accept_faults.refusing.load(Ordering::SeqCst) {
                    drop(client);
                    continue;
                }
                let faults = Arc::clone(&accept_faults);
                // Taken now: a reset (or the proxy's drop) while dialing upstream must end this
                // connection too.
                let epoch = faults.epoch.load(Ordering::SeqCst);
                tokio::spawn(serve(client, upstream, faults, epoch));
            }
        });
        Ok(Self {
            port,
            faults,
            accept_task,
        })
    }

    /// URL to connect the client to, e.g. `mqtt://127.0.0.1:41235`.
    pub fn url(&self) -> String {
        format!("mqtt://127.0.0.1:{}", self.port)
    }

    /// Port the client should connect to.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Connections accepted so far (including refused ones).
    pub fn accepted(&self) -> usize {
        self.faults.accepted.load(Ordering::SeqCst)
    }

    /// Delays every forwarded chunk by `latency`, in whole milliseconds rounded up (zero: no
    /// delay).
    pub fn set_latency(&self, latency: Duration) {
        let ms = u64::try_from(latency.as_micros().div_ceil(1000)).unwrap_or(u64::MAX);
        self.faults.latency_ms.store(ms, Ordering::SeqCst);
    }

    /// Holds back all traffic without closing anything while `stalled`.
    pub fn set_stalled(&self, stalled: bool) {
        self.faults.stalled.store(stalled, Ordering::SeqCst);
    }

    /// Forwards in writes of at most `bytes` in both directions (`None`: as read).
    pub fn set_slice(&self, bytes: Option<usize>) {
        self.set_slice_towards_broker(bytes);
        self.set_slice_towards_client(bytes);
    }

    /// Like [`Self::set_slice`], client → broker only.
    pub fn set_slice_towards_broker(&self, bytes: Option<usize>) {
        self.faults.slice_up.store(bytes.unwrap_or(0), Ordering::SeqCst);
    }

    /// Like [`Self::set_slice`], broker → client only.
    pub fn set_slice_towards_client(&self, bytes: Option<usize>) {
        self.faults.slice_down.store(bytes.unwrap_or(0), Ordering::SeqCst);
    }

    /// Accepts and immediately drops new connections while `refusing`.
    pub fn set_refusing(&self, refusing: bool) {
        self.faults.refusing.store(refusing, Ordering::SeqCst);
    }

    /// Aborts every connection that is open right now (RST towards the client).
    pub fn reset_all(&self) {
        self.faults.epoch.fetch_add(1, Ordering::SeqCst);
        self.faults.reset.notify_waiters();
    }
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        self.accept_task.abort();
        self.faults.stopped.store(true, Ordering::SeqCst);
        self.reset_all();
    }
}

/// How [`pump`] ended.
enum PumpEnd {
    /// The reading side closed, or the writing side is gone.
    Closed,
    /// The reading side failed, a reset for one.
    Failed,
}

/// Dials `upstream` for `client` and forwards between them until either side closes (passed
/// on as FIN, an upstream reset as RST), or [`FaultProxy::reset_all`] aborts them, also while
/// dialing (RST towards the client).
async fn serve(client: TcpStream, upstream: SocketAddr, faults: Arc<Faults>, epoch: u64) {
    let reset = faults.reset.notified();
    tokio::pin!(reset);
    reset.as_mut().enable();
    if faults.epoch.load(Ordering::SeqCst) != epoch || faults.stopped.load(Ordering::SeqCst) {
        return abort(client);
    }
    let upstream = tokio::select! {
        dialed = TcpStream::connect(upstream) => match dialed {
            Ok(upstream) => upstream,
            Err(_) => return,
        },
        () = &mut reset => return abort(client),
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);
    let (mut client_read, mut client_write) = client.into_split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();
    // An upstream that failed (a broker reset) is passed on as a reset too.
    let was_reset = tokio::select! {
        () = &mut reset => true,
        _ = pump(&mut client_read, &mut upstream_write, &faults, &faults.slice_up) => false,
        end = pump(&mut upstream_read, &mut client_write, &faults, &faults.slice_down) => {
            matches!(end, PumpEnd::Failed)
        }
    };
    if was_reset {
        if let Ok(client) = client_read.reunite(client_write) {
            abort(client);
        }
    } else {
        // A broker that closed after its last packet (a refused CONNACK, a DISCONNECT): the
        // client reads all of it, then the close.
        let _ = client_write.shutdown().await;
    }
}

/// Drops `client` with RST instead of FIN, like a crashed peer.
fn abort(client: TcpStream) {
    #[allow(
        deprecated,
        reason = "tokio deprecates set_linger for its blocking close; the RST is the point"
    )]
    let _ = client.set_linger(Some(Duration::ZERO));
}

/// Copies `from` to `to` under the faults, in chunks of `slice` bytes (0: as read). A stalled
/// link holds back a close as it holds back data.
async fn pump(from: &mut OwnedReadHalf, to: &mut OwnedWriteHalf, faults: &Faults, slice: &AtomicUsize) -> PumpEnd {
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let read = from.read(&mut buf).await;
        let latency = faults.latency_ms.load(Ordering::SeqCst);
        if latency > 0 && matches!(read, Ok(1..)) {
            tokio::time::sleep(Duration::from_millis(latency)).await;
        }
        // Last: a stall set during the latency holds this chunk back too.
        while faults.stalled.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let read = match read {
            Ok(0) => return PumpEnd::Closed,
            Err(_) => return PumpEnd::Failed,
            Ok(n) => n,
        };
        let slice = match slice.load(Ordering::SeqCst) {
            0 => read,
            n => n,
        };
        for chunk in buf[..read].chunks(slice) {
            if to.write_all(chunk).await.is_err() || to.flush().await.is_err() {
                return PumpEnd::Closed;
            }
            if slice < read {
                tokio::task::yield_now().await;
            }
        }
    }
}

impl std::fmt::Debug for FaultProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FaultProxy")
            .field("port", &self.port)
            .finish_non_exhaustive()
    }
}
