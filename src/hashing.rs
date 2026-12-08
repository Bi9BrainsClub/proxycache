// hashing.rs — raw-хэширование, блоки, LCP, мета-файлы (аналог hashing.py)

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn sha256_hex(text: &str) -> String {
    let mut h = Sha256::new();
    h.update(text.as_bytes());
    hex::encode(h.finalize())
}

/// Контент сообщений без ролей, разделённый двойным переводом строки.
pub fn raw_prefix(messages: &Value) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(arr) = messages.as_array() {
        for msg in arr {
            let content = match msg.get("content") {
                Some(Value::String(s)) => s.clone(),
                Some(other) => other.to_string(),
                None => String::new(),
            };
            let content = content.trim().to_string();
            if !content.is_empty() {
                parts.push(content);
            }
        }
    }
    parts.join("\n\n").trim().to_string()
}

/// слова: \w+ в нижнем регистре (как re.findall(r"\w+", text.lower()))
pub fn words_from_text(text: &str) -> Vec<String> {
    let re = regex::Regex::new(r"\w+").expect("valid regex");
    re.find_iter(&text.to_lowercase())
        .map(|m| m.as_str().to_string())
        .collect()
}

pub fn block_hashes_from_text(text: &str, wpb: usize) -> Vec<String> {
    let words = words_from_text(text);
    let mut hashes = Vec::new();
    let mut i = 0;
    while i < words.len() {
        let end = (i + wpb).min(words.len());
        let block = words[i..end].join(" ");
        hashes.push(sha256_hex(&block));
        i = end;
    }
    hashes
}

pub fn lcp_blocks(b1: &[String], b2: &[String]) -> usize {
    let n = b1.len().min(b2.len());
    let mut i = 0;
    while i < n && b1[i] == b2[i] {
        i += 1;
    }
    i
}

pub fn prefix_key_sha256(text: &str) -> String {
    sha256_hex(text)
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Все *.meta.json, отсортированные по mtime (новые первые).
pub fn scan_all_meta(meta_dir: &str) -> Vec<Value> {
    let dir = Path::new(meta_dir);
    let mut files: Vec<(std::time::SystemTime, std::path::PathBuf)> = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().map(|e| e == "json").unwrap_or(false)
                && path
                    .file_name()
                    .map(|f| f.to_string_lossy().ends_with(".meta.json"))
                    .unwrap_or(false)
            {
                if let Ok(md) = entry.metadata() {
                    if let Ok(mt) = md.modified() {
                        files.push((mt, path));
                    }
                }
            }
        }
    }
    files.sort_by_key(|a| std::cmp::Reverse(a.0));

    let mut metas = Vec::new();
    for (_, path) in files {
        match fs::read_to_string(&path) {
            Ok(txt) => match serde_json::from_str::<Value>(&txt) {
                Ok(meta) => metas.push(meta),
                Err(e) => tracing::warn!("scan_meta_fail {}: {}", path.display(), e),
            },
            Err(e) => tracing::warn!("scan_meta_fail {}: {}", path.display(), e),
        }
    }
    metas
}

/// Лучший кандидат на restore среди мета-файлов ТОЛЬКО текущей модели.
pub fn find_best_restore_candidate(
    req_blocks: &[String],
    wpb: usize,
    th: f64,
    model_id: &str,
    meta_dir: &str,
) -> Option<(String, f64)> {
    let metas = scan_all_meta(meta_dir);
    let mut best_key: Option<String> = None;
    let mut best_ratio = 0.0f64;

    for meta in &metas {
        if meta.get("model_id").and_then(|v| v.as_str()) != Some(model_id) {
            continue;
        }
        let meta_wpb = meta.get("wpb").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        if meta_wpb != wpb {
            continue;
        }
        let cand_blocks: Vec<String> = meta
            .get("blocks")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();

        let lcp = lcp_blocks(req_blocks, &cand_blocks);
        let denom = req_blocks.len().min(cand_blocks.len()).max(1);
        let ratio = lcp as f64 / denom as f64;

        if ratio >= th && ratio > best_ratio {
            best_ratio = ratio;
            best_key = meta.get("key").and_then(|v| v.as_str()).map(|s| s.to_string());
        }
    }

    best_key.map(|k| (k, best_ratio))
}

pub fn write_meta(
    meta_dir: &str,
    key: &str,
    prefix_text: &str,
    blocks: &[String],
    wpb: usize,
    model_id: &str,
) -> anyhow::Result<()> {
    let meta = json!({
        "key": key,
        "model_id": model_id,
        "prefix_len": prefix_text.chars().count(),
        "wpb": wpb,
        "blocks": blocks,
        "timestamp": now_secs(),
    });
    let path = Path::new(meta_dir).join(format!("{}.meta.json", key));
    let txt = serde_json::to_string_pretty(&meta)?;
    fs::write(path, txt)?;
    Ok(())
}