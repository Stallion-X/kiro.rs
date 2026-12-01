use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn event_stream_frame(headers: &[(&str, &str)], payload: &str) -> Vec<u8> {
    let mut encoded_headers = Vec::new();
    for (name, value) in headers {
        encoded_headers.push(name.len() as u8);
        encoded_headers.extend_from_slice(name.as_bytes());
        encoded_headers.push(7);
        encoded_headers.extend_from_slice(&(value.len() as u16).to_be_bytes());
        encoded_headers.extend_from_slice(value.as_bytes());
    }

    let total_length = 16 + encoded_headers.len() + payload.len();
    let mut frame = Vec::with_capacity(total_length);
    frame.extend_from_slice(&(total_length as u32).to_be_bytes());
    frame.extend_from_slice(&(encoded_headers.len() as u32).to_be_bytes());
    let prelude_crc = crate::kiro::parser::crc::crc32(&frame);
    frame.extend_from_slice(&prelude_crc.to_be_bytes());
    frame.extend_from_slice(&encoded_headers);
    frame.extend_from_slice(payload.as_bytes());
    let message_crc = crate::kiro::parser::crc::crc32(&frame);
    frame.extend_from_slice(&message_crc.to_be_bytes());
    frame
}

fn exception_frame() -> Vec<u8> {
    event_stream_frame(
        &[(":message-type", "exception"), (":exception-type", "error")],
        &format!(r#"{{"message":"{TRANSIENT_UPSTREAM_ERROR}"}}"#),
    )
}

fn assistant_frame() -> Vec<u8> {
    event_stream_frame(
        &[
            (":message-type", "event"),
            (":event-type", "assistantResponseEvent"),
        ],
        r#"{"content":"recovered"}"#,
    )
}

fn reasoning_frame(text: &str, signature: Option<&str>) -> Vec<u8> {
    let payload = serde_json::json!({
        "text": text,
        "signature": signature,
    });
    event_stream_frame(
        &[
            (":message-type", "event"),
            (":event-type", "reasoningContentEvent"),
        ],
        &payload.to_string(),
    )
}

fn redacted_reasoning_frame(data: &str) -> Vec<u8> {
    let payload = serde_json::json!({"redactedContent": data});
    event_stream_frame(
        &[
            (":message-type", "event"),
            (":event-type", "reasoningContentEvent"),
        ],
        &payload.to_string(),
    )
}

fn metadata_only_frame() -> Vec<u8> {
    [
        event_stream_frame(
            &[(":message-type", "event"), (":event-type", "meteringEvent")],
            "{}",
        ),
        event_stream_frame(
            &[
                (":message-type", "event"),
                (":event-type", "contextUsageEvent"),
            ],
            r#"{"contextUsagePercentage":67.0}"#,
        ),
    ]
    .concat()
}

fn completion_metadata_frame() -> Vec<u8> {
    [
        event_stream_frame(
            &[(":message-type", "event"), (":event-type", "metadataEvent")],
            r#"{"stopReason":"end_turn","tokenUsage":{"outputTokens":0}}"#,
        ),
        event_stream_frame(
            &[
                (":message-type", "event"),
                (":event-type", "contextUsageEvent"),
            ],
            r#"{"contextUsagePercentage":30.57}"#,
        ),
    ]
    .concat()
}

fn reasoning_extraction_frame() -> Vec<u8> {
    event_stream_frame(
        &[(":message-type", "event"), (":event-type", "metadataEvent")],
        r#"{"stopReason":"CONTENT_FILTERED","stopDetails":{"refusal":{"category":"REASONING_EXTRACTION","explanation":"The selected model cannot continue this conversation."}}}"#,
    )
}

fn upstream_error_frame() -> Vec<u8> {
    event_stream_frame(
        &[
            (":message-type", "error"),
            (":error-code", "ThrottlingException"),
        ],
        "rate exceeded",
    )
}

async fn response_server<B>(body: B) -> (String, tokio::task::JoinHandle<()>)
where
    B: Fn(usize) -> Vec<u8> + Clone + Send + Sync + 'static,
{
    let attempts = Arc::new(AtomicUsize::new(0));
    let app = axum::Router::new().route(
        "/",
        axum::routing::get(move || {
            let attempts = attempts.clone();
            let body = body.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                axum::body::Body::from(body(attempt))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener should bind");
    let address = listener
        .local_addr()
        .expect("listener should have an address");
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("test server should run");
    });
    (format!("http://{address}/"), server)
}

async fn truncated_response_server(
    body: Vec<u8>,
) -> (
    String,
    usize,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener should bind");
    let address = listener
        .local_addr()
        .expect("listener should have an address");
    let declared_length = body.len() + 64;
    let (close_tx, close_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut first_socket, _) = listener.accept().await.expect("client should connect");
        let mut request = [0_u8; 4096];
        let _ = first_socket
            .read(&mut request)
            .await
            .expect("first request should be readable");
        let first_body = exception_frame();
        let first_headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            first_body.len()
        );
        first_socket
            .write_all(first_headers.as_bytes())
            .await
            .expect("first headers should be written");
        first_socket
            .write_all(&first_body)
            .await
            .expect("first body should be written");
        drop(first_socket);

        let (mut socket, _) = listener.accept().await.expect("client should connect");
        let _ = socket
            .read(&mut request)
            .await
            .expect("retry request should be readable");
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {declared_length}\r\nConnection: close\r\n\r\n"
        );
        socket
            .write_all(headers.as_bytes())
            .await
            .expect("headers should be written");
        socket
            .write_all(&body)
            .await
            .expect("partial body should be written");
        close_rx
            .await
            .expect("test should request connection close");
    });
    (
        format!("http://{address}/"),
        declared_length,
        close_tx,
        server,
    )
}

async fn truncated_reasoning_then_recovery_server(
    recovery: Vec<u8>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener should bind");
    let address = listener
        .local_addr()
        .expect("listener should have an address");
    let server = tokio::spawn(async move {
        let mut request = [0_u8; 4096];
        let (mut first_socket, _) = listener.accept().await.expect("client should connect");
        let _ = first_socket
            .read(&mut request)
            .await
            .expect("first request should be readable");
        let incomplete = reasoning_frame("incomplete reasoning", None);
        let first_headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            incomplete.len() + 64
        );
        first_socket
            .write_all(first_headers.as_bytes())
            .await
            .expect("first headers should be written");
        first_socket
            .write_all(&incomplete)
            .await
            .expect("incomplete reasoning should be written");
        drop(first_socket);

        let (mut second_socket, _) = listener.accept().await.expect("client should retry");
        let _ = second_socket
            .read(&mut request)
            .await
            .expect("retry request should be readable");
        let second_headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            recovery.len()
        );
        second_socket
            .write_all(second_headers.as_bytes())
            .await
            .expect("retry headers should be written");
        second_socket
            .write_all(&recovery)
            .await
            .expect("recovery body should be written");
    });
    (format!("http://{address}/"), server)
}

async fn collect(response: KiroStreamResponse) -> anyhow::Result<Vec<u8>> {
    let mut stream = Box::pin(response.bytes_stream());
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        body.extend_from_slice(&chunk?);
    }
    Ok(body)
}

#[test]
fn transient_exception_matching_is_exact() {
    // Given: exact, wrapped, and merely containing variants of the upstream message.
    let exact = Event::Exception {
        exception_type: "error".to_string(),
        message: format!(r#"{{"message":"{TRANSIENT_UPSTREAM_ERROR}"}}"#),
    };
    let longer = Event::Exception {
        exception_type: "error".to_string(),
        message: format!(r#"{{"message":"prefix {TRANSIENT_UPSTREAM_ERROR}"}}"#),
    };

    // When: stream-start retry eligibility is evaluated.
    let exact_retryable = is_retryable_start_event(&exact);
    let longer_retryable = is_retryable_start_event(&longer);

    // Then: only the protocol's exact transient message is retried.
    assert!(exact_retryable);
    assert!(!longer_retryable);
}

#[tokio::test]
async fn transient_first_event_is_retried_before_response_is_exposed() {
    // Given: the first HTTP stream contains metadata plus the exception, then a valid response.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let metadata = event_stream_frame(
        &[(":message-type", "event"), (":event-type", "unknown")],
        "{}",
    );
    let (url, server) = response_server(move |attempt| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        if attempt == 0 {
            [metadata.clone(), exception_frame()].concat()
        } else {
            assistant_frame()
        }
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the downstream begins consuming the response body.
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    let actual = collect(response)
        .await
        .expect("the second stream should be exposed");
    server.abort();

    // Then: probing is lazy, retries once, and replays only the recovered bytes.
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(actual, assistant_frame());
}

#[tokio::test]
async fn unsigned_reasoning_is_retried_before_response_is_exposed() {
    // Given: one attempt moves from reasoning to answer without the required signature.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let recovered = [
        reasoning_frame("complete reasoning", Some("sig-valid")),
        assistant_frame(),
    ]
    .concat();
    let expected = recovered.clone();
    let (url, server) = response_server(move |attempt| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        if attempt == 0 {
            [
                reasoning_frame("incomplete reasoning", None),
                assistant_frame(),
            ]
            .concat()
        } else {
            recovered.clone()
        }
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the downstream consumes the stream.
    let actual = collect(response)
        .await
        .expect("the signed retry should be exposed");
    server.abort();

    // Then: no bytes from the invalid attempt escape to the Anthropic client.
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn signed_reasoning_is_exposed_without_retry() {
    // Given: the first attempt supplies the required signature.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let expected = [
        reasoning_frame("reasoning", Some("sig-valid")),
        assistant_frame(),
    ]
    .concat();
    let body = expected.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        body.clone()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the downstream consumes the stream.
    let actual = collect(response)
        .await
        .expect("the signed stream should be exposed");
    server.abort();

    // Then: valid reasoning is replayed unchanged from the first attempt.
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn separately_delivered_reasoning_signature_is_exposed_without_retry() {
    // Given: Kiro sends reasoning text and its signature in separate events.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let expected = [
        reasoning_frame("reasoning", None),
        reasoning_frame("", Some("sig-valid")),
        assistant_frame(),
    ]
    .concat();
    let body = expected.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        body.clone()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    let actual = collect(response)
        .await
        .expect("the complete reasoning block should be exposed");
    server.abort();

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn redacted_reasoning_is_exposed_without_signature() {
    // Given: redacted reasoning is a complete block and does not carry a signature.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let expected = [redacted_reasoning_frame("opaque"), assistant_frame()].concat();
    let body = expected.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        body.clone()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    let actual = collect(response)
        .await
        .expect("redacted reasoning should remain valid");
    server.abort();

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn repeated_unsigned_reasoning_fails_without_exposing_partial_bytes() {
    // Given: every attempt transitions to answer content without a reasoning signature.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        [reasoning_frame("incomplete", None), assistant_frame()].concat()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    let mut stream = response.bytes_stream();
    let error = stream
        .next()
        .await
        .expect("the exhausted stream should emit an error")
        .expect_err("unsigned reasoning must remain a visible failure after retries");
    server.abort();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert!(error.downcast_ref::<BufferedStreamError>().is_some());
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn truncated_unsigned_reasoning_retries_without_leaking_partial_bytes() {
    // Given: the transport drops after unsigned reasoning, matching an unexpected body EOF.
    let expected = [
        reasoning_frame("reasoning", Some("sig-valid")),
        assistant_frame(),
    ]
    .concat();
    let (url, server) = truncated_reasoning_then_recovery_server(expected.clone()).await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the first upstream body ends before its declared length.
    let actual = collect(response)
        .await
        .expect("the signed retry should recover the stream");
    server.await.expect("test server should exit");

    // Then: only the complete signed attempt reaches the Anthropic stream converter.
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn repeated_transient_exception_is_exposed_after_three_attempts() {
    // Given: every upstream attempt returns the same transient exception.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        exception_frame()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the retry budget is exhausted.
    let actual = collect(response)
        .await
        .expect("the final exception should remain readable");
    server.abort();

    // Then: the third exception is surfaced without a fourth request.
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(actual, exception_frame());
}

#[tokio::test]
async fn metadata_only_completion_is_not_safe_model_output() {
    // Given: Kiro completes a turn with metadata and context events but no content.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let expected = completion_metadata_frame();
    let body = expected.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        body.clone()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the completion witness reaches the startup probe without any model output.
    let error = collect(response)
        .await
        .expect_err("metadata alone must not count as safe model output");
    server.abort();

    // Then: the empty completion is rejected instead of opening the probe.
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(error.to_string().contains("first safe model output"));
}

#[tokio::test]
async fn metadata_refusal_is_exposed_without_retry() {
    // Given: Kiro explicitly refuses the conversation instead of producing content.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let expected = reasoning_extraction_frame();
    let body = expected.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        body.clone()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the refusal reaches the startup probe.
    let error = collect(response)
        .await
        .expect_err("the explicit refusal must be returned without replaying a prefix");
    server.abort();

    // Then: the refusal is surfaced without an internal model or reasoning downgrade.
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(error.to_string().contains("CONTENT_FILTERED/REASONING_EXTRACTION"));
}

#[tokio::test]
async fn upstream_error_after_unsigned_reasoning_is_exposed_without_retry() {
    // Given: Kiro fails with a non-transient error while reasoning is still unsigned.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let expected = [reasoning_frame("pending", None), upstream_error_frame()].concat();
    let body = expected.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        body.clone()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the error reaches the startup probe.
    let actual = collect(response)
        .await
        .expect("the upstream error must reach the SSE converter");
    server.abort();

    // Then: the error is replayed once instead of being retried as a missing signature.
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn bookkeeping_between_reasoning_and_signature_is_exposed_without_retry() {
    // Given: metering and context usage arrive before the reasoning signature.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let expected = [
        reasoning_frame("first ", None),
        metadata_only_frame(),
        reasoning_frame("second", Some("sig-valid")),
        assistant_frame(),
    ]
    .concat();
    let body = expected.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        body.clone()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the downstream consumes the stream.
    let actual = collect(response)
        .await
        .expect("bookkeeping events must not invalidate pending reasoning");
    server.abort();

    // Then: the signed stream is replayed unchanged from the first attempt.
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn metadata_only_eof_records_event_diagnostics_without_retry() {
    // Given: every response contains complete metering and context events but no model output.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        metadata_only_frame()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the stream ends without a model output event.
    let error = collect(response)
        .await
        .expect_err("metadata-only EOF must remain an error");
    server.abort();

    // Then: the diagnostic identifies the received events without logging user content.
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(error.to_string().contains("first safe model output"));
    let diagnostic = error
        .downcast_ref::<BufferedStreamError>()
        .and_then(|error| error.eof_diagnostic())
        .expect("EOF diagnostics should be preserved");
    assert_eq!(
        diagnostic.event_types,
        ["meteringEvent", "contextUsageEvent"]
    );
    assert_eq!(diagnostic.events_decoded, 2);
    assert_eq!(diagnostic.context_usage_percentage, Some(67.0));
    assert!(diagnostic.decoder_error.is_none());
}

#[tokio::test]
async fn empty_stream_is_retried_then_reported_as_an_error() {
    // Given: all upstream attempts end cleanly without any EventStream event.
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = attempts.clone();
    let (url, server) = response_server(move |_| {
        server_attempts.fetch_add(1, Ordering::SeqCst);
        Vec::new()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: no attempt produces a terminal event.
    let error = collect(response)
        .await
        .expect_err("an empty stream must not look like success");
    server.abort();

    // Then: the retry budget is used and EOF remains visible.
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert!(error.to_string().contains("before its first event"));
    let diagnostic = error
        .downcast_ref::<BufferedStreamError>()
        .and_then(|error| error.eof_diagnostic())
        .expect("EOF diagnostics should be preserved");
    assert_eq!(diagnostic.attempt, 3);
    assert_eq!(diagnostic.content_length, Some(0));
    assert_eq!(diagnostic.bytes_read, 0);
    assert_eq!(diagnostic.chunks_read, 0);
    assert_eq!(diagnostic.http_version, reqwest::Version::HTTP_11);
    assert!(!diagnostic.stream_id.is_nil());
    assert!(diagnostic.decoder_error.is_none());
    assert!(diagnostic.event_types.is_empty());
    assert_eq!(diagnostic.events_decoded, 0);
}

#[tokio::test]
async fn incomplete_first_frame_preserves_eof_diagnostics() {
    // Given: complete metadata followed by a partial frame.
    let frame = assistant_frame();
    let partial_length = 12;
    let body_length = metadata_only_frame().len() + partial_length;
    let (url, server) = response_server(move |_| {
        [metadata_only_frame(), frame[..partial_length].to_vec()].concat()
    })
    .await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: the transport reaches EOF but the decoder still has an incomplete frame.
    let error = collect(response)
        .await
        .expect_err("an incomplete first frame must not look like a clean empty stream");
    server.abort();

    // Then: the final error retains both response metadata and the decoder failure.
    let diagnostic = error
        .downcast_ref::<BufferedStreamError>()
        .and_then(|error| error.eof_diagnostic())
        .expect("EOF diagnostics should be preserved");
    assert_eq!(diagnostic.attempt, 3);
    assert_eq!(diagnostic.content_length, Some(body_length as u64));
    assert_eq!(diagnostic.bytes_read, body_length);
    assert!(diagnostic.chunks_read > 0);
    assert!(diagnostic.decoder_error.is_some());
    assert_eq!(diagnostic.events_decoded, 2);
    assert!(error.chain().any(|source| {
        source.downcast_ref::<StreamTruncatedError>().is_some()
    }));
}

#[tokio::test]
async fn truncated_http_body_preserves_transport_diagnostics() {
    // Given: HTTP declares a body longer than the valid first event it sends.
    let body = assistant_frame();
    let body_length = body.len();
    let (url, declared_length, close_tx, server) = truncated_response_server(body).await;
    let initial = reqwest::get(url.clone())
        .await
        .expect("initial response should arrive");
    let retry_url = url.clone();
    let response =
        KiroStreamResponse::with_retry_request(initial, move || reqwest::get(retry_url.clone()));

    // When: reqwest receives the valid first event, then observes an early EOF.
    let mut stream = response.bytes_stream();
    let first_chunk = stream
        .next()
        .await
        .expect("the first chunk should arrive")
        .expect("the first chunk should be valid");
    close_tx.send(()).expect("server should still be waiting");
    let error = stream
        .next()
        .await
        .expect("the transport error should arrive")
        .expect_err("the truncated body must fail");
    server.await.expect("test server should exit");

    // Then: the transport failure retains correlation, framing, and read progress.
    let diagnostic = error
        .downcast_ref::<StreamReadError>()
        .expect("transport diagnostics should be preserved");
    assert_eq!(first_chunk.len(), body_length);
    assert_eq!(diagnostic.content_length, Some(declared_length as u64));
    assert_eq!(diagnostic.bytes_read, body_length);
    assert_eq!(diagnostic.http_version, reqwest::Version::HTTP_11);
    assert!(!diagnostic.stream_id.is_nil());
    assert!(!diagnostic.source_chain().is_empty());
    assert!(!diagnostic.is_timeout());
}
