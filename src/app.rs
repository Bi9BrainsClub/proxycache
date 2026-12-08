// app.rs — HTTP-приложение (аналог app.py)

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::StreamExt;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::cache;
use crate::config::Config;
use crate::hashing as hs;
use crate::llama_client::LlamaClient;
use crate::slot_manager::{GSlot, SlotManager};

const ACQUIRE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
const STREAM_QUEUE_SIZE: usize = 16;

type FuncType = fn(axum::body::Bytes) -> Result<axum::body::Bytes, std::convert::Infallible>;

/// Применяет лимиты кеша (ГБ / число записей), вытесняя самые старые записи.
fn enforce_cache_limits(state: &Arc<AppState>) {
    let max_bytes = if state.cfg.max_cache_gb > 0.0 {
        (state.cfg.max_cache_gb * 1024.0 * 1024.0 * 1024.0) as u64
    } else {
        0
    };
    cache::enforce_limits(
        &state.cfg.meta_dir,
        state.cfg.slot_dir.as_deref(),
        max_bytes,
        state.cfg.max_cache_entries,
    );
}

fn infallible_wrap(
    b: axum::body::Bytes,
) -> Result<axum::body::Bytes, std::convert::Infallible> {
    Ok(b)
}

pub struct AppState {
    pub cfg: Config,
    pub clients: Vec<Arc<LlamaClient>>,
    pub sm: Arc<SlotManager>,
}

pub async fn models(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    Json(json!({ "data": [{ "id": state.cfg.model_id }] }))
}

/// Тело ответа со стримом: при дропе (в т.ч. обрыв соединения клиентом)
/// в отделённой задаче делает save_after + write_meta и освобождает слот.
struct CleanupStream {
    rx: futures::stream::Map<
        ReceiverStream<axum::body::Bytes>,
        FuncType,
    >,
    cleanup: Option<CleanupCtx>,
}

struct CleanupCtx {
    state: Arc<AppState>,
    g: GSlot,
    key: String,
    prefix: String,
    blocks: Vec<String>,
    model_id: String,
    wpb: usize,
    permit: tokio::sync::OwnedSemaphorePermit,
}

impl tokio_stream::Stream for CleanupStream {
    type Item = Result<axum::body::Bytes, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_next_unpin(cx)
    }
}

impl Drop for CleanupStream {
    fn drop(&mut self) {
        if let Some(ctx) = self.cleanup.take() {
            // Сохранение в отдельной задаче, защищённой от отмены (аналог shield).
            tokio::spawn(async move {
                let g = ctx.g;
                let key16 = &ctx.key[..ctx.key.len().min(16)];
                let ok = match tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    ctx.state.sm.save_after(g, &ctx.key),
                )
                .await
                {
                    Ok(ok) => ok,
                    Err(_) => {
                        tracing::warn!("save_after_timeout g={:?} key={}", g, key16);
                        false
                    }
                };
                if let Err(e) = hs::write_meta(
                    &ctx.state.cfg.meta_dir,
                    &ctx.key,
                    &ctx.prefix,
                    &ctx.blocks,
                    ctx.wpb,
                    &ctx.model_id,
                ) {
                    tracing::warn!("write_meta_exception key={}: {}", key16, e);
                }
                enforce_cache_limits(&ctx.state);
                drop(ctx.permit); // гарантированное освобождение слота
                tracing::info!("stream_reader_done g={:?} key={} saved={}", g, key16, ok);
            });
        }
    }
}

pub async fn chat(
    State(state): State<Arc<AppState>>,
    req: axum::extract::Request,
) -> Response {
    let t0 = std::time::Instant::now();
    let (parts, body_bytes) = req.into_parts();
    let _ = parts;
    let data: Value = match axum::body::to_bytes(body_bytes, usize::MAX).await {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({})),
        Err(_) => json!({}),
    };

    let messages = data.get("messages").cloned().unwrap_or_else(|| json!([]));
    let stream = data.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
    let client_model = data
        .get("model")
        .and_then(|v| v.as_str())
        .unwrap_or(&state.cfg.model_id)
        .to_string();

    let backend_model_id = state.clients[0].get_model_id().await;

    let prefix = hs::raw_prefix(&messages);
    let full_for_key = format!("{}\n{}", backend_model_id, prefix);
    let key = hs::prefix_key_sha256(&full_for_key);
    let blocks = hs::block_hashes_from_text(&prefix, state.cfg.words_per_block);
    let n_words = hs::words_from_text(&prefix).len();
    let is_big = n_words > state.cfg.big_threshold_words;

    let mut restore_key: Option<String> = None;
    if is_big {
        if let Some((rk, ratio)) = hs::find_best_restore_candidate(
            &blocks,
            state.cfg.words_per_block,
            state.cfg.lcp_th,
            &backend_model_id,
            &state.cfg.meta_dir,
        ) {
            tracing::info!(
                "restore_candidate basename={} ratio={:.3}",
                &rk[..rk.len().min(16)],
                ratio
            );
            restore_key = Some(rk);
        } else {
            tracing::info!("restore_candidate none");
        }
    } else {
        tracing::info!(
            "small_request n_words={} threshold={}",
            n_words,
            state.cfg.big_threshold_words
        );
    }

    tracing::info!(
        "before_acquire is_big={} restore_key={}",
        is_big,
        restore_key
            .as_ref()
            .map(|k| k[..k.len().min(16)].to_string())
            .unwrap_or_else(|| "None".into())
    );

    let (g, permit, restored) = match state
        .sm
        .acquire_for_request(
            if is_big { restore_key.as_deref() } else { None },
            ACQUIRE_TIMEOUT,
        )
        .await
    {
        Ok(v) => v,
        Err(e) => {
            tracing::error!(
                "acquire_timeout is_big={} restore_key={}",
                is_big,
                restore_key
                    .as_ref()
                    .map(|k| k[..k.len().min(16)].to_string())
                    .unwrap_or_else(|| "None".into())
            );
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("all slots busy, please retry later ({})", e) })),
            )
                .into_response();
        }
    };

    tracing::info!("after_acquire g={:?} restored={:?}", g, restored);
    let (be_id, slot_id) = g;
    let client = &state.clients[be_id];

    let mut body = data.as_object().cloned().unwrap_or_default();
    body.insert("model".into(), json!(client_model));
    body.insert("cache_prompt".into(), json!(is_big));
    body.insert("n_keep".into(), json!(-1));

    let mut opts = body
        .get("options")
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    opts.insert("slot_id".into(), json!(slot_id));
    opts.insert("id_slot".into(), json!(slot_id));
    opts.insert("n_keep".into(), json!(-1));
    opts.insert("cache_prompt".into(), json!(is_big));
    body.insert("options".into(), Value::Object(opts));
    let body = Value::Object(body);

    tracing::info!(
        "dispatch be={} slot={} is_big={} (restore_target={} restored={} model_id={})",
        be_id,
        slot_id,
        is_big,
        restore_key
            .as_ref()
            .map(|k| k[..k.len().min(16)].to_string())
            .unwrap_or_else(|| "None".into()),
        restored.map(|b| b.to_string()).unwrap_or_else(|| "None".into()),
        backend_model_id
    );

    if stream {
        let resp = match client
            .chat_completions_stream(&body, Some(slot_id as i64))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                drop(permit);
                tracing::error!("chat_error g={:?} key={}: {}", g, &key[..16], e);
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        };

        if resp.status() != StatusCode::OK {
            let status = resp.status();
            let err_txt = resp.text().await.unwrap_or_default();
            drop(permit);
            return (
                StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
                Json(json!({ "error": err_txt })),
            )
                .into_response();
        }

        // reader: чтение из llama.cpp в фоне, пуш чанков в очередь
        let (tx, rx) = mpsc::channel::<axum::body::Bytes>(STREAM_QUEUE_SIZE);
        let key_for_reader = key.clone();
        tokio::spawn(async move {
            let mut byte_stream = resp.bytes_stream();
            loop {
                match byte_stream.next().await {
                    Some(Ok(chunk)) if !chunk.is_empty() => {
                        // таймаут защищает от вечного зависания на полной очереди
                        match tokio::time::timeout(
                            std::time::Duration::from_secs(5),
                            tx.send(chunk),
                        )
                        .await
                        {
                            Ok(Ok(())) => {}
                            _ => {
                                tracing::warn!(
                                    "stream_reader_cancelled_put g={:?} key={}",
                                    g,
                                    &key_for_reader[..key_for_reader.len().min(16)]
                                );
                                break;
                            }
                        }
                    }
                    Some(Err(e)) => {
                        tracing::error!(
                            "stream_reader_error g={:?} key={}: {}",
                            g,
                            &key_for_reader[..key_for_reader.len().min(16)],
                            e
                        );
                        break;
                    }
                    _ => break, // конец потока или None
                }
            }
            // tx дропается здесь — закрывает канал для стрима
        });

        let cleanup = CleanupCtx {
            state: state.clone(),
            g,
            key: key.clone(),
            prefix: prefix.clone(),
            blocks: blocks.clone(),
            model_id: backend_model_id.clone(),
            wpb: state.cfg.words_per_block,
            permit,
        };

        let body_stream = CleanupStream {
            rx: ReceiverStream::new(rx).map(infallible_wrap),
            cleanup: Some(cleanup),
        };

        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::CONNECTION, "keep-alive")
            .body(Body::from_stream(body_stream))
            .unwrap()
            .into_response()
    } else {
        let out = match client
            .chat_completions_json(&body, Some(slot_id as i64))
            .await
        {
            Ok(v) => v,
            Err(e) => {
                drop(permit);
                tracing::error!("chat_error g={:?} key={}: {}", g, &key[..16], e);
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        };

        let mut ok = false;
        if is_big {
            ok = state.sm.save_after(g, &key).await;
            if let Err(e) = hs::write_meta(
                &state.cfg.meta_dir,
                &key,
                &prefix,
                &blocks,
                state.cfg.words_per_block,
                &backend_model_id,
            ) {
                tracing::warn!("write_meta_exception key={}: {}", &key[..16], e);
            }
            enforce_cache_limits(&state);
        }
        drop(permit); // освобождение слота

        tracing::info!(
            "json_done g={:?} key={} saved={} is_big={} dur_ms={}",
            g,
            &key[..key.len().min(16)],
            ok,
            is_big,
            t0.elapsed().as_millis()
        );
        (StatusCode::OK, Json(out)).into_response()
    }
}