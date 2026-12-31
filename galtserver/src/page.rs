// SPDX-License-Identifier: AGPL-3.0-only

//! The web page, which is read once and then served from memory.

use std::collections::BTreeMap;
use std::io::{ErrorKind, Write};
use std::net::IpAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Context;
use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use http::header::{
    ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, ETAG, HeaderValue,
    IF_NONE_MATCH, RETRY_AFTER, VARY,
};
use http::{HeaderMap, Response, StatusCode};
use tracing::warn;

use crate::http::{Body, body, empty, text};
use crate::limits::Limit;

/// All that is served. Whatever else is in the folder may be a note, a backup or a key of whoever runs this.
const FILES: [(&str, &str); 9] = [
    ("galtweb.js", "text/javascript; charset=utf-8"),
    ("galtweb_bg.wasm", "application/wasm"),
    ("icon.svg", "image/svg+xml"),
    ("index.html", "text/html; charset=utf-8"),
    ("licenses.txt", "text/plain; charset=utf-8"),
    ("page.css", "text/css; charset=utf-8"),
    ("page.js", "text/javascript; charset=utf-8"),
    ("player.js", "text/javascript; charset=utf-8"),
    ("watch.js", "text/javascript; charset=utf-8"),
];

pub struct Page {
    /// By path.
    files: BTreeMap<String, File>,
    pub limit: Limit,
    bytes: AtomicU64,
}

struct File {
    kind: HeaderValue,
    /// Changes whenever the content does.
    tag: HeaderValue,
    plain: Bytes,
    packed: Bytes,
}

impl File {
    fn new(kind: &'static str, plain: Vec<u8>) -> anyhow::Result<Self> {
        let mut packed = GzEncoder::new(Vec::new(), Compression::best());
        packed.write_all(&plain)?;
        let hash = blake3::hash(&plain).to_hex();
        Ok(Self {
            kind: HeaderValue::from_static(kind),
            tag: HeaderValue::from_str(&format!("\"{}\"", &hash[..16]))?,
            plain: plain.into(),
            packed: packed.finish()?.into(),
        })
    }
}

impl Page {
    /// Reads the files of the page. The settings are not taken from the folder.
    pub fn read(
        folder: Option<&Path>,
        settings: &serde_json::Value,
        limit: Limit,
    ) -> anyhow::Result<Self> {
        let mut files = BTreeMap::new();
        if let Some(folder) = folder {
            for (name, kind) in FILES {
                let content = match std::fs::read(folder.join(name)) {
                    Err(error) if error.kind() == ErrorKind::NotFound => {
                        warn!(
                            "{name} is missing in {}, so the page may not work",
                            folder.display()
                        );
                        continue;
                    }
                    read => read.with_context(|| format!("could not read {name} of the page"))?,
                };
                files.insert(format!("/{name}"), File::new(kind, content)?);
            }
            let index = files.remove("/index.html");
            let index = index.with_context(|| format!("no page in {}", folder.display()))?;
            files.insert("/".into(), index);
        }
        let settings = File::new("application/json", serde_json::to_vec(settings)?)?;
        files.insert("/settings.json".into(), settings);
        Ok(Self {
            files,
            limit,
            bytes: AtomicU64::new(0),
        })
    }

    /// Bytes sent so far, as far as browsers took them.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    pub fn answer(&self, path: &str, headers: &HeaderMap, ip: IpAddr) -> Response<Body> {
        let path = if path == "/index.html" { "/" } else { path };
        let Some(file) = self.files.get(path) else {
            return text(StatusCode::NOT_FOUND, "there is nothing here");
        };
        let lists = |name, value: &str| {
            let given = headers.get(name).and_then(|given| given.to_str().ok());
            given.is_some_and(|given| {
                given
                    .split(',')
                    .any(|given| given.trim().starts_with(value))
            })
        };
        let is_known = file.tag.to_str().is_ok_and(|tag| lists(IF_NONE_MATCH, tag));
        let is_packed = lists(ACCEPT_ENCODING, "gzip");
        let mut answer = if is_known {
            empty(StatusCode::NOT_MODIFIED)
        } else {
            let content = if is_packed { &file.packed } else { &file.plain };
            if let Err(wait) = self.limit.take(ip, content.len()) {
                let mut answer = text(
                    StatusCode::TOO_MANY_REQUESTS,
                    "Too many people at your address, or everywhere, are opening this page. Try again soon.",
                );
                let seconds = HeaderValue::from(wait.as_secs().max(1));
                answer.headers_mut().insert(RETRY_AFTER, seconds);
                return answer;
            }
            self.bytes
                .fetch_add(content.len() as u64, Ordering::Relaxed);
            Response::new(body(content.clone()))
        };
        let headers = answer.headers_mut();
        headers.insert(ETAG, file.tag.clone());
        headers.insert(CONTENT_TYPE, file.kind.clone());
        headers.insert(VARY, HeaderValue::from_static("accept-encoding"));
        // Browsers ask each time whether it changed. So nobody gets parts of two versions after an update.
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        if is_packed && !is_known {
            headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        }
        answer
    }
}
