//! Any bytes into an HTTP listener connection, over an in-memory stream. The
//! first input byte picks the listener: odd is `http2 = true` (HTTP/1.1, or
//! h2c when the rest starts with the HTTP/2 preface), even is the default,
//! HTTP/1.1 only. The server never panics, always closes the connection,
//! answers with well-formed HTTP/1 status lines or HTTP/2 frames (never
//! HTTP/2 when HTTP/1.1 only), and leaves no task behind.
#![no_main]

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use forkline_engine::Engine;
use forkline_fuzz::{H2_PREFACE, assert_h2_frames, assert_no_task_left};
use libfuzzer_sys::fuzz_target;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

static RUNTIME: LazyLock<tokio::runtime::Runtime> =
    LazyLock::new(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap());
static ENGINE: LazyLock<Arc<Engine>> = LazyLock::new(forkline_fuzz::engine);
static ROUTES: LazyLock<BTreeMap<String, String>> = LazyLock::new(|| BTreeMap::from([("/p".into(), "p".into())]));

fuzz_target!(|input: &[u8]| {
    let Some((mode, data)) = input.split_first() else { return };
    let http2 = mode & 1 == 1;
    RUNTIME.block_on(async {
        let (mut client, server) = tokio::io::duplex(1 << 20);
        let task = tokio::spawn(forkline_server::http::serve_stream(server, ENGINE.clone(), &ROUTES, http2));
        let _ = client.write_all(data).await;
        let _ = client.shutdown().await;
        let mut out = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut out)).await;
        assert!(read.is_ok(), "the connection did not close");
        drop(client);
        task.await.unwrap();
        // From hyper-util 0.1.22 the preface is found by the HTTP/1 parser,
        // which skips blank-line bytes (CR, LF) before a request, so a preface
        // after them is served as HTTP/2. Older versions answer in HTTP/1.
        let blank = data.iter().take_while(|b| matches!(b, b'\r' | b'\n')).count();
        let preface =
            data.starts_with(H2_PREFACE) || (data[blank..].starts_with(H2_PREFACE) && !out.starts_with(b"HTTP/1."));
        if http2 && preface {
            assert_h2_frames(&out);
        } else if !out.is_empty() {
            // HTTP/1.0 requests are answered in HTTP/1.0.
            assert!(
                out.starts_with(b"HTTP/1.1 ") || out.starts_with(b"HTTP/1.0 "),
                "not an HTTP/1 response: {:?}",
                String::from_utf8_lossy(&out)
            );
            let code = &out[9..12.min(out.len())];
            assert!(code.len() == 3 && code.iter().all(u8::is_ascii_digit), "bad status line");
        }
        assert_no_task_left().await;
    });
});
