//! Opt-in song info for the Amuse now playing widget by 6K Labs (and other stream
//! widgets that read the same thing): `http://127.0.0.1:9863/query`.
//!
//! It answers the way Pear Desktop's Amuse plugin does, which is what Amuse's YouTube
//! Music option asks for: `GET /query` (or `/api`) gives what's playing as JSON, read
//! only, and `GET /` says the server is up. The widget runs in a web page (a browser
//! source in OBS, or the dashboard at 6klabs.com), so unlike the remote control this
//! one answers browsers: CORS is open and Chrome's local network preflight is allowed.
//! It can't change anything, only say what's playing.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};

/// The port Amuse looks on; YouTube Music Desktop's companion server and Pear Desktop's
/// plugin both use it, so only one of them can be on at a time.
pub const PORT: u16 = 9863;

const MAX_REQUEST: usize = 8 * 1024;

/// What `/query` answers, in Pear Desktop's shape.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Info {
    pub player: Player,
    pub track: Track,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Player {
    pub has_song: bool,
    pub is_paused: bool,
    /// Seconds.
    pub seekbar_current_position: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Track {
    /// Seconds.
    pub duration: u64,
    pub title: String,
    pub author: String,
    pub cover: String,
    pub url: String,
    pub id: String,
    pub is_advertisement: bool,
}

impl Default for Info {
    fn default() -> Self {
        Self {
            player: Player { has_song: false, is_paused: true, seekbar_current_position: 0 },
            track: Track {
                duration: 0,
                title: String::new(),
                author: String::new(),
                cover: String::new(),
                url: String::new(),
                id: String::new(),
                is_advertisement: false,
            },
        }
    }
}

impl Info {
    pub fn playing(id: &str, title: &str, author: &str, cover: Option<String>, paused: bool, position: u64, duration: u64) -> Self {
        Self {
            player: Player { has_song: true, is_paused: paused, seekbar_current_position: position },
            track: Track {
                duration,
                title: title.to_owned(),
                author: author.to_owned(),
                cover: cover.unwrap_or_default(),
                url: format!("https://music.youtube.com/watch?v={id}"),
                id: id.to_owned(),
                is_advertisement: false,
            },
        }
    }
}

pub struct Amuse {
    state: watch::Sender<Info>,
    /// Dropping it (or `stop`) ends the server thread.
    stop: Option<oneshot::Sender<()>>,
    /// When `/query` was last asked, in Unix seconds.
    last_asked: Arc<AtomicU64>,
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

impl Amuse {
    pub fn new() -> Self {
        let (state, rx) = watch::channel(Info::default());
        drop(rx);
        Self { state, stop: None, last_asked: Arc::default() }
    }

    pub fn is_running(&self) -> bool {
        self.stop.is_some()
    }

    /// Whether a widget asked lately, so the position is kept moving while the window
    /// is hidden.
    pub fn being_read(&self) -> bool {
        self.is_running() && now_secs().saturating_sub(self.last_asked.load(Ordering::Relaxed)) < 5
    }

    /// Listen until [`Self::stop`]. A port already taken (YouTube Music Desktop or Pear
    /// Desktop open) is retried, so it starts once that app closes.
    pub fn start(&mut self) {
        if self.stop.is_some() {
            return;
        }
        let (stop_tx, stop_rx) = oneshot::channel();
        let state = self.state.subscribe();
        let last_asked = self.last_asked.clone();
        let spawned = std::thread::Builder::new().name("amuse".into()).spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => {
                    log::warn!("amuse: {e}");
                    return;
                }
            };
            rt.block_on(run(state, stop_rx, last_asked));
        });
        if let Err(e) = spawned {
            log::warn!("amuse: {e}");
            return;
        }
        self.stop = Some(stop_tx);
    }

    pub fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }

    pub fn publish(&self, info: Info) {
        self.state.send_if_modified(|cur| {
            if *cur == info {
                false
            } else {
                *cur = info;
                true
            }
        });
    }
}

impl Drop for Amuse {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn run(state: watch::Receiver<Info>, mut stop: oneshot::Receiver<()>, last_asked: Arc<AtomicU64>) {
    let mut logged = false;
    loop {
        tokio::select! {
            _ = &mut stop => return,
            bound = TcpListener::bind(("127.0.0.1", PORT)) => {
                match bound {
                    Ok(listener) => {
                        log::info!("amuse on http://127.0.0.1:{PORT}/query");
                        logged = false;
                        // `localhost` may resolve to IPv6 in the browser.
                        let v6 = TcpListener::bind(("::1", PORT)).await.ok();
                        tokio::select! {
                            _ = &mut stop => return,
                            _ = accept_loop(listener, state.clone(), last_asked.clone()) => {}
                            _ = async {
                                match v6 {
                                    Some(l) => accept_loop(l, state.clone(), last_asked.clone()).await,
                                    None => std::future::pending().await,
                                }
                            } => {}
                        }
                    }
                    Err(e) => {
                        if !logged {
                            log::warn!("amuse on 127.0.0.1:{PORT}: {e}");
                            logged = true;
                        }
                        tokio::select! {
                            _ = &mut stop => return,
                            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                        }
                    }
                }
            }
        }
    }
}

async fn accept_loop(listener: TcpListener, state: watch::Receiver<Info>, last_asked: Arc<AtomicU64>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let state = state.clone();
        let last_asked = last_asked.clone();
        tokio::spawn(async move {
            if let Err(e) = tokio::time::timeout(Duration::from_secs(5), handle(stream, state, last_asked)).await {
                log::debug!("amuse client: {e}");
            }
        });
    }
}

/// The request's method and path, once its head has arrived.
fn request_line(head: &[u8]) -> Option<(&str, &str)> {
    let line = std::str::from_utf8(head.split(|&b| b == b'\n').next()?).ok()?;
    let mut parts = line.trim_end_matches('\r').split(' ');
    let method = parts.next()?;
    let target = parts.next()?;
    Some((method, target.split('?').next().unwrap_or(target)))
}

/// One request, one answer, then the connection closes.
async fn handle(mut stream: TcpStream, state: watch::Receiver<Info>, last_asked: Arc<AtomicU64>) -> std::io::Result<()> {
    let mut head = Vec::with_capacity(1024);
    let mut buf = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut buf).await?;
        if n == 0 || head.len() + n > MAX_REQUEST {
            return Ok(());
        }
        head.extend_from_slice(&buf[..n]);
    }
    let (status, content_type, body) = respond(request_line(&head), &state, &last_asked);
    let reply = format!(
        "HTTP/1.1 {status}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: GET, OPTIONS\r\n\
         Access-Control-Allow-Headers: *\r\n\
         Access-Control-Allow-Private-Network: true\r\n\
         Cache-Control: no-store\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(reply.as_bytes()).await?;
    stream.shutdown().await
}

fn respond(request: Option<(&str, &str)>, state: &watch::Receiver<Info>, last_asked: &AtomicU64) -> (&'static str, &'static str, String) {
    const TEXT: &str = "text/plain; charset=UTF-8";
    const JSON: &str = "application/json; charset=UTF-8";
    match request {
        Some(("OPTIONS", _)) => ("204 No Content", TEXT, String::new()),
        Some(("GET", "/")) => ("200 OK", TEXT, "Amuse API server is running. GET /query to get song info.".into()),
        Some(("GET", "/query" | "/api")) => {
            last_asked.store(now_secs(), Ordering::Relaxed);
            let body = serde_json::to_string(&*state.borrow()).unwrap_or_else(|_| "{}".into());
            ("200 OK", JSON, body)
        }
        Some(("GET", _)) => ("404 Not Found", TEXT, "Not Found".into()),
        Some(_) => ("405 Method Not Allowed", TEXT, "Method Not Allowed".into()),
        None => ("400 Bad Request", TEXT, "Bad Request".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_answer_has_pear_desktops_shape() {
        let info = Info::playing("dQw4w9WgXcQ", "Song", "Artist", Some("https://img".into()), false, 12, 200);
        let v: serde_json::Value = serde_json::to_value(&info).unwrap();
        assert_eq!(v["player"]["hasSong"], true);
        assert_eq!(v["player"]["isPaused"], false);
        assert_eq!(v["player"]["seekbarCurrentPosition"], 12);
        assert_eq!(v["track"]["title"], "Song");
        assert_eq!(v["track"]["author"], "Artist");
        assert_eq!(v["track"]["cover"], "https://img");
        assert_eq!(v["track"]["duration"], 200);
        assert_eq!(v["track"]["id"], "dQw4w9WgXcQ");
        assert_eq!(v["track"]["url"], "https://music.youtube.com/watch?v=dQw4w9WgXcQ");
        assert_eq!(v["track"]["isAdvertisement"], false);
        let none: serde_json::Value = serde_json::to_value(Info::default()).unwrap();
        assert_eq!(none["player"]["hasSong"], false);
    }

    #[test]
    fn requests_are_routed() {
        let (_tx, rx) = watch::channel(Info::default());
        let asked = AtomicU64::new(0);
        assert_eq!(request_line(b"GET /query?x=1 HTTP/1.1\r\nHost: a\r\n\r\n"), Some(("GET", "/query")));
        assert_eq!(respond(Some(("GET", "/query")), &rx, &asked).0, "200 OK");
        assert!(asked.load(Ordering::Relaxed) > 0);
        assert_eq!(respond(Some(("GET", "/api")), &rx, &asked).1, "application/json; charset=UTF-8");
        assert_eq!(respond(Some(("OPTIONS", "/query")), &rx, &asked).0, "204 No Content");
        assert_eq!(respond(Some(("GET", "/")), &rx, &asked).0, "200 OK");
        assert_eq!(respond(Some(("GET", "/nope")), &rx, &asked).0, "404 Not Found");
        assert_eq!(respond(Some(("POST", "/query")), &rx, &asked).0, "405 Method Not Allowed");
        assert_eq!(respond(None, &rx, &asked).0, "400 Bad Request");
    }

    #[test]
    fn a_widget_in_a_web_page_gets_an_answer() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let info = Info::playing("dQw4w9WgXcQ", "Song", "Artist", None, true, 3, 60);
            let (_tx, rx) = watch::channel(info);
            tokio::spawn(accept_loop(listener, rx, Arc::default()));
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(b"GET /query HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: https://6klabs.com\r\n\r\n").await.unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).await.unwrap();
            assert!(out.starts_with("HTTP/1.1 200 OK\r\n"), "{out}");
            assert!(out.contains("Access-Control-Allow-Origin: *\r\n"));
            assert!(out.contains("\"title\":\"Song\""));
            assert!(out.contains("\"isPaused\":true"));
        });
    }
}
