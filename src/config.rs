// config.rs — конфигурация прокси из config.toml (аналог config.py)
//
// Приоритет: переменные окружения переопределяют значения из config.toml.
// Поиск config.toml: $CONFIG_FILE → ./config.toml → config.toml рядом с exe.

use serde::Deserialize;
use std::env;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize)]
pub struct BackendConf {
    pub url: String,
    #[serde(default = "default_n_slots")]
    pub n_slots: u32,
}

fn default_n_slots() -> u32 {
    2
}

/// Значения по умолчанию (совпадают с прежним поведением env-конфига).
#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct FileConfig {
    pub port: u16,
    pub model_id: String,
    pub backends: Vec<BackendConf>,
    pub words_per_block: usize,
    pub big_threshold_words: usize,
    pub lcp_th: f64,
    pub meta_dir: String,
    /// Директория slot-файлов llama.cpp (для удаления при вытеснении).
    pub slot_dir: Option<String>,
    /// Лимит кеша в ГБ; 0 = без ограничения по размеру.
    pub max_cache_gb: f64,
    /// Лимит числа записей кеша; 0 = без ограничения.
    pub max_cache_entries: usize,
    pub request_timeout: f64,
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            port: 8081,
            model_id: "llama.cpp".to_string(),
            backends: vec![BackendConf {
                url: "http://127.0.0.1:8000".to_string(),
                n_slots: 2,
            }],
            words_per_block: 100,
            big_threshold_words: 500,
            lcp_th: 0.6,
            meta_dir: "kv_meta".to_string(),
            slot_dir: None,
            max_cache_gb: 0.0,
            max_cache_entries: 0,
            request_timeout: 600.0,
        }
    }
}

#[derive(Clone)]
pub struct Config {
    pub backends: Vec<BackendConf>,
    pub words_per_block: usize,
    pub big_threshold_words: usize,
    pub lcp_th: f64,
    pub meta_dir: String,
    pub slot_dir: Option<String>,
    pub max_cache_gb: f64,
    pub max_cache_entries: usize,
    pub request_timeout: f64,
    pub model_id: String,
    pub port: u16,
}

fn env_u32(key: &str) -> Option<u32> {
    env::var(key).ok().and_then(|v| v.parse().ok())
}

fn env_usize(key: &str) -> Option<usize> {
    env::var(key).ok().and_then(|v| v.parse().ok())
}

fn env_f64(key: &str) -> Option<f64> {
    env::var(key).ok().and_then(|v| v.parse().ok())
}

fn find_config_file() -> Option<PathBuf> {
    // 1) явный путь из окружения
    if let Ok(p) = env::var("CONFIG_FILE") {
        let path = PathBuf::from(&p);
        if path.is_file() {
            return Some(path);
        }
        tracing::warn!("CONFIG_FILE={} не найден", p);
    }
    // 2) ./config.toml (от текущей директории)
    let cwd = Path::new("config.toml");
    if cwd.is_file() {
        return Some(cwd.to_path_buf());
    }
    // 3) config.toml рядом с исполняемым файлом
    if let Ok(exe) = env::current_exe() {
        if let Some(dir) = exe.parent() {
            let next_to_exe = dir.join("config.toml");
            if next_to_exe.is_file() {
                return Some(next_to_exe);
            }
        }
    }
    None
}

impl Config {
    pub fn load() -> Config {
        let mut file_cfg = FileConfig::default();
        let mut source = "default".to_string();

        if let Some(path) = find_config_file() {
            match std::fs::read_to_string(&path) {
                Ok(txt) => match toml::from_str::<FileConfig>(&txt) {
                    Ok(fc) => {
                        file_cfg = fc;
                        source = path.display().to_string();
                    }
                    Err(e) => tracing::error!("config.toml parse error: {} (используются значения по умолчанию)", e),
                },
                Err(e) => tracing::error!("config.toml read error: {}", e),
            }
        } else {
            tracing::info!("config.toml не найден — используются значения по умолчанию");
        }

        // Переопределения из окружения (имеют приоритет над файлом)
        let backends = match env::var("BACKENDS") {
            Ok(raw) if !raw.trim().is_empty() => {
                serde_json::from_str::<Vec<BackendConf>>(&raw).unwrap_or(file_cfg.backends)
            }
            _ => {
                if let Ok(url) = env::var("LLAMA_URL") {
                    let mut b = file_cfg.backends;
                    if let Some(first) = b.first_mut() {
                        first.url = url;
                    }
                    b
                } else {
                    file_cfg.backends
                }
            }
        };
        let n_slots_override = env_u32("N_SLOTS");

        let meta_dir_raw = env::var("META_DIR").unwrap_or(file_cfg.meta_dir.clone());
        let meta_dir = Path::new(&meta_dir_raw);
        let meta_dir_abs = if meta_dir.is_relative() {
            env::current_dir().unwrap_or_default().join(meta_dir)
        } else {
            meta_dir.to_path_buf()
        };
        let _ = std::fs::create_dir_all(&meta_dir_abs);

        let mut backends = backends;
        if let Some(n) = n_slots_override {
            for b in backends.iter_mut() {
                b.n_slots = n;
            }
        }

        tracing::info!(
            "config_loaded source={} port={} backends={}",
            source,
            file_cfg.port,
            backends.len()
        );

        Config {
            backends,
            words_per_block: env_usize("WORDS_PER_BLOCK").unwrap_or(file_cfg.words_per_block),
            big_threshold_words: env_usize("BIG_THRESHOLD_WORDS")
                .unwrap_or(file_cfg.big_threshold_words),
            lcp_th: env_f64("LCP_TH").unwrap_or(file_cfg.lcp_th),
            meta_dir: meta_dir_abs.display().to_string(),
            slot_dir: env::var("SLOT_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .or(file_cfg.slot_dir.filter(|s| !s.trim().is_empty())),
            max_cache_gb: env_f64("MAX_CACHE_GB").unwrap_or(file_cfg.max_cache_gb),
            max_cache_entries: env_usize("MAX_CACHE_ENTRIES")
                .unwrap_or(file_cfg.max_cache_entries),
            request_timeout: env_f64("REQUEST_TIMEOUT").unwrap_or(file_cfg.request_timeout),
            model_id: env::var("MODEL_ID").unwrap_or(file_cfg.model_id),
            port: env_u32("PORT").map(|p| p as u16).unwrap_or(file_cfg.port),
        }
    }
}