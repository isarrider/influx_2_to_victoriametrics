//! HTTP requests with basic auth and retries.
//!
//! Retry policy (same as the former Python version):
//!
//! | outcome                              | action                                  |
//! |--------------------------------------|-----------------------------------------|
//! | 2xx                                  | return the response                     |
//! | 4xx except 429                       | fail at once (a retry would not help)   |
//! | 429, 5xx, connection/timeout errors  | retry with backoff 2 s, 4 s, ... 60 s   |

use std::io::Read;
use std::thread::sleep;
use std::time::Duration;

use anyhow::{bail, Result};
use base64::Engine as _;

/// Optional basic auth credentials.
#[derive(Clone, Debug, Default)]
pub struct Auth {
    pub user: Option<String>,
    pub password: Option<String>,
}

/// One HTTP request description.
pub struct Req<'a> {
    pub method: &'a str,
    pub url: &'a str,
    /// Query parameters, URL-encoded by ureq.
    pub query: &'a [(&'a str, &'a str)],
    pub headers: &'a [(&'a str, &'a str)],
    /// Request body; `None` sends no body.
    pub body: Option<&'a [u8]>,
    pub auth: Option<&'a Auth>,
    /// Total attempts (1 = no retry).
    pub attempts: u32,
}

/// Build an agent with the given read timeout.
pub fn agent(read_timeout_s: u64) -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(10))
        .timeout_read(Duration::from_secs(read_timeout_s))
        .timeout_write(Duration::from_secs(600))
        .build()
}

/// Send a request, retrying transient failures. Returns the (2xx) response.
pub fn send(agent: &ureq::Agent, r: &Req) -> Result<ureq::Response> {
    let mut delay = 2u64;
    let attempts = r.attempts.max(1);
    for attempt in 1..=attempts {
        let mut rq = agent.request(r.method, r.url);
        for (k, v) in r.query {
            rq = rq.query(k, v);
        }
        for (k, v) in r.headers {
            rq = rq.set(k, v);
        }
        if let Some(a) = r.auth {
            if let Some(user) = &a.user {
                let tok = base64::engine::general_purpose::STANDARD.encode(format!(
                    "{}:{}",
                    user,
                    a.password.as_deref().unwrap_or("")
                ));
                rq = rq.set("Authorization", &format!("Basic {tok}"));
            }
        }
        let res = match r.body {
            Some(b) => rq.send_bytes(b),
            None => rq.call(),
        };
        let err = match res {
            Ok(resp) => return Ok(resp),
            Err(ureq::Error::Status(code, resp)) => {
                let body = body_snippet(resp);
                if (400..500).contains(&code) && code != 429 {
                    bail!("{} {} -> HTTP {code}: {body}", r.method, r.url);
                }
                format!("HTTP {code}: {body}")
            }
            Err(ureq::Error::Transport(t)) => t.to_string(),
        };
        if attempt == attempts {
            bail!(
                "{} {} failed after {attempts} attempts: {err}",
                r.method,
                r.url
            );
        }
        log!(
            "  {} failed ({err}), retry {attempt}/{} in {delay}s",
            r.method,
            attempts - 1
        );
        sleep(Duration::from_secs(delay));
        delay = (delay * 2).min(60);
    }
    unreachable!("loop returns or bails")
}

/// First 500 bytes of an error body, for messages.
fn body_snippet(resp: ureq::Response) -> String {
    let mut buf = Vec::new();
    let _ = resp.into_reader().take(500).read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).trim().to_string()
}
