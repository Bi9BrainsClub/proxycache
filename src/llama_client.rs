// llama_client.rs — HTTP-клиент к llama.cpp (аналог llama_client.py)

use anyhow::Result;
use reqwest::Client;
use serde_json::{json, Value};

pub struct LlamaClient {
    base_url: String,
    client: Client,
}

impl LlamaClient {
    pub fn new(base_url: &str, request_timeout: f64) -> Self {
        let base_url = base_url.trim_end_matches('/').to_string();
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs_f64(request_timeout))
            .pool_max_idle_per_host(20)
            .pool_idle_timeout(Some(std::time::Duration::from_secs(90)))
            .build()
            .expect("reqwest client");
        tracing::info!("client_init url={}", base_url);
        Self { base_url, client }
    }

    /// Дублирование slot_id в root/options/query.
    fn with_slot_id(body: &Value, slot_id: Option<i64>) -> (Value, Vec<(&'static str, i64)>) {
        let Some(slot_id) = slot_id else {
            return (body.clone(), vec![]);
        };

        let mut new_body = body.as_object().cloned().unwrap_or_default();
        new_body.insert("_slot_id".into(), json!(slot_id));
        new_body.insert("slot_id".into(), json!(slot_id));
        new_body.insert("id_slot".into(), json!(slot_id));

        let mut opts = new_body
            .get("options")
            .and_then(|v| v.as_object())
            .cloned()
            .unwrap_or_default();
        opts.insert("slot_id".into(), json!(slot_id));
        opts.insert("id_slot".into(), json!(slot_id));
        new_body.insert("options".into(), Value::Object(opts));

        (
            Value::Object(new_body),
            vec![("slot_id", slot_id), ("id_slot", slot_id)],
        )
    }

    /// Стриминговый запрос: сырой поток байтов.
    pub async fn chat_completions_stream(
        &self,
        body: &Value,
        slot_id: Option<i64>,
    ) -> Result<reqwest::Response> {
        let (body2, query) = Self::with_slot_id(body, slot_id);
        let resp = self
            .client
            .post(format!("{}/v1/chat/completions", self.base_url))
            .query(&query)
            .json(&body2)
            .send()
            .await?;
        Ok(resp)
    }

    /// Не-стримовый запрос: строгий JSON-парсинг с fallback на не-JSON тело.
    /// Возвращает либо JSON-ответ провайдера, либо error-объект (как в Python).
    pub async fn chat_completions_json(
        &self,
        body: &Value,
        slot_id: Option<i64>,
    ) -> Result<Value> {
        let (body2, query) = Self::with_slot_id(body, slot_id);
        let resp = self
            .client
            .post(format!("{}/v1/chat/completions", self.base_url))
            .query(&query)
            .json(&body2)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            anyhow::bail!("provider status {}", status);
        }

        let ctype = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let raw = resp.text().await.unwrap_or_default();

        if !ctype.contains("application/json") {
            tracing::error!(
                "non_stream_non_json content_type={} raw_len={}",
                ctype,
                raw.len()
            );
            return Ok(json!({
                "object": "error",
                "message": "provider returned non-JSON",
                "raw": &raw[..raw.len().min(2048)],
            }));
        }

        match serde_json::from_str::<Value>(&raw) {
            Ok(v) => Ok(v),
            Err(e) => {
                tracing::error!(
                    "non_stream_json_parse_error status={} raw_len={} err={}",
                    status,
                    raw.len(),
                    e
                );
                Ok(json!({
                    "object": "error",
                    "message": "invalid json from provider",
                    "raw": &raw[..raw.len().min(2048)],
                }))
            }
        }
    }

    /// /slots save: filename в JSON-теле (иначе 500 на некоторых сборках).
    pub async fn save_slot(&self, slot_id: i64, basename: &str) -> Result<bool> {
        let resp = self
            .client
            .post(format!("{}/slots/{}", self.base_url, slot_id))
            .query(&[("action", "save")])
            .json(&json!({ "filename": basename }))
            .send()
            .await?;

        if resp.status() == reqwest::StatusCode::INTERNAL_SERVER_ERROR {
            tracing::warn!(
                "save_slot_500 slot={} basename={}",
                slot_id,
                &basename[..basename.len().min(16)]
            );
            return Ok(false);
        }

        resp.error_for_status()?;
        Ok(true)
    }

    pub async fn restore_slot(&self, slot_id: i64, basename: &str) -> Result<bool> {
        let resp = self
            .client
            .post(format!("{}/slots/{}", self.base_url, slot_id))
            .query(&[("action", "restore")])
            .json(&json!({ "filename": basename }))
            .send()
            .await?;

        if resp.status() != reqwest::StatusCode::OK {
            tracing::warn!(
                "restore_slot_status={} slot={} basename={}",
                resp.status(),
                slot_id,
                &basename[..basename.len().min(16)]
            );
            return Ok(false);
        }

        Ok(true)
    }

    /// id модели у конкретного llama.cpp; "unknown" при ошибке.
    pub async fn get_model_id(&self) -> String {
        match self.client.get(format!("{}/v1/models", self.base_url)).send().await {
            Ok(resp) => match resp.json::<Value>().await {
                Ok(data) => data
                    .get("data")
                    .and_then(|v| v.as_array())
                    .and_then(|a| a.first())
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown")
                    .to_string(),
                Err(e) => {
                    tracing::warn!(
                        "get_model_id_fail base_url={} err={}",
                        self.base_url,
                        e
                    );
                    "unknown".to_string()
                }
            },
            Err(e) => {
                tracing::warn!("get_model_id_fail base_url={} err={}", self.base_url, e);
                "unknown".to_string()
            }
        }
    }
}