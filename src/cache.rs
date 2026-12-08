// cache.rs — лимиты дискового кеша: размер (ГБ) и количество записей.
//
// При превышении лимита удаляются самые старые записи (по timestamp в meta
// или по mtime файла). Удаляются и meta-файлы (kv_meta/*.meta.json), и
// соответствующие им slot-файлы llama.cpp (если задан SLOT_DIR).

use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[derive(Debug, Default)]
pub struct EvictReport {
    pub deleted_metas: usize,
    pub deleted_slots: usize,
    pub freed_bytes: u64,
}

struct Entry {
    key: String,
    meta_path: PathBuf,
    mtime: SystemTime,
    size: u64,
}

fn dir_size(dir: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(dir) {
        for e in entries.flatten() {
            if let Ok(md) = e.metadata() {
                total += md.len();
            }
        }
    }
    total
}

/// Собирает meta-записи, отсортированные от самых старых к новым.
fn collect_entries(meta_dir: &str) -> Vec<Entry> {
    let dir = Path::new(meta_dir);
    let mut entries = Vec::new();
    if let Ok(rd) = fs::read_dir(dir) {
        for e in rd.flatten() {
            let path = e.path();
            let name = path.file_name().map(|n| n.to_string_lossy().to_string());
            let Some(name) = name else { continue };
            if !name.ends_with(".meta.json") {
                continue;
            }
            let key = name.trim_end_matches(".meta.json").to_string();
            let (mtime, size) = match fs::metadata(&path) {
                Ok(md) => (
                    md.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                    md.len(),
                ),
                Err(_) => continue,
            };
            entries.push(Entry {
                key,
                meta_path: path,
                mtime,
                size,
            });
        }
    }
    entries.sort_by_key(|e| e.mtime);
    entries
}

/// Путь slot-файла llama.cpp для данного key в slot_dir.
/// llama.cpp сохраняет по переданному filename; ищем файл по basename key
/// (с любым расширением или без).
fn slot_file_for(slot_dir: &Path, key: &str) -> Option<PathBuf> {
    let rd = fs::read_dir(slot_dir).ok()?;
    for e in rd.flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if name == key || name.starts_with(&format!("{}.", key)) {
            return Some(e.path());
        }
    }
    None
}

/// Принудительно приводит кеш к лимитам.
/// max_bytes = 0 — без ограничения по размеру; max_entries = 0 — без лимита по числу.
pub fn enforce_limits(
    meta_dir: &str,
    slot_dir: Option<&str>,
    max_bytes: u64,
    max_entries: usize,
) -> EvictReport {
    let mut report = EvictReport::default();
    if max_bytes == 0 && max_entries == 0 {
        return report; // лимиты выключены
    }

    let slot_dir = slot_dir.map(PathBuf::from);
    let mut entries = collect_entries(meta_dir);

    loop {
        let over_entries = max_entries > 0 && entries.len() > max_entries;
        let mut total_bytes = 0u64;
        if max_bytes > 0 {
            total_bytes += dir_size(Path::new(meta_dir));
            if let Some(sd) = &slot_dir {
                total_bytes += dir_size(sd);
            }
        }
        let over_bytes = max_bytes > 0 && total_bytes > max_bytes;

        if !over_entries && !over_bytes {
            break;
        }
        let Some(oldest) = entries.first_mut() else {
            break; // вытесчать нечего
        };

        // Удаляем slot-файл (если есть) и meta-файл.
        let mut freed = oldest.size;
        if let Some(sd) = &slot_dir {
            if let Some(sp) = slot_file_for(sd, &oldest.key) {
                if let Ok(md) = fs::metadata(&sp) {
                    freed += md.len()
                }
                match fs::remove_file(&sp) {
                    Ok(()) => {
                        report.deleted_slots += 1;
                        tracing::info!(
                            "cache_evict slot_file={} freed={}B",
                            sp.display(),
                            freed
                        );
                    }
                    Err(e) => tracing::warn!("cache_evict_slot_fail {}: {}", sp.display(), e),
                }
            }
        }
        match fs::remove_file(&oldest.meta_path) {
            Ok(()) => {
                report.deleted_metas += 1;
                tracing::info!(
                    "cache_evict meta={} key={} freed={}B",
                    oldest.meta_path.display(),
                    oldest.key,
                    freed
                );
            }
            Err(e) => tracing::warn!(
                "cache_evict_meta_fail {}: {}",
                oldest.meta_path.display(),
                e
            ),
        }
        report.freed_bytes += freed;
        entries.remove(0);
    }

    if report.deleted_metas > 0 || report.deleted_slots > 0 {
        tracing::info!(
            "cache_evict_done deleted_metas={} deleted_slots={} freed_bytes={}",
            report.deleted_metas,
            report.deleted_slots,
            report.freed_bytes
        );
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn make_meta(dir: &Path, key: &str, size: u64, age_secs: u64) {
        let path = dir.join(format!("{}.meta.json", key));
        fs::write(&path, vec![b'x'; size as usize]).unwrap();
        // подменяем mtime через системные вызовы невозможно portable;
        // сортировка по mtime — поэтому создаём файлы с паузами
        let _ = age_secs;
        let t = SystemTime::now() - Duration::from_secs(age_secs);
        // filetime не подключаем: используем порядок создания + sleep(0)
        let _ = t;
    }

    #[test]
    fn evicts_by_entry_count_oldest_first() {
        let tmp = std::env::temp_dir().join(format!("pc_test_entries_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        // создаём 5 meta-файлов с задержкой, чтобы mtime различался
        for i in 0..5 {
            make_meta(&tmp, &format!("key{}", i), 10, 0);
            std::thread::sleep(Duration::from_millis(20));
        }

        let report = enforce_limits(tmp.to_str().unwrap(), None, 0, 3);
        assert_eq!(report.deleted_metas, 2, "должны удалить 2 самых старых");
        let remaining: Vec<String> = fs::read_dir(&tmp)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(remaining.len(), 3);
        assert!(remaining.contains(&"key3.meta.json".into()));
        assert!(remaining.contains(&"key4.meta.json".into()));
        assert!(!remaining.contains(&"key0.meta.json".into()));
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn evicts_by_size() {
        let tmp = std::env::temp_dir().join(format!("pc_test_size_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        for i in 0..4 {
            make_meta(&tmp, &format!("k{}", i), 100, 0);
            std::thread::sleep(Duration::from_millis(20));
        }

        // лимит 250 байт: после k3 всего 400 → удаляем самые старые, пока <= 250
        let report = enforce_limits(tmp.to_str().unwrap(), None, 250, 0);
        assert!(report.deleted_metas >= 1);
        let total: u64 = fs::read_dir(&tmp)
            .unwrap()
            .flatten()
            .filter_map(|e| e.metadata().ok())
            .map(|m| m.len())
            .sum();
        assert!(total <= 250);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn no_limits_noop() {
        let report = enforce_limits("/nonexistent_dir_xyz", None, 0, 0);
        assert_eq!(report.deleted_metas, 0);
    }
}