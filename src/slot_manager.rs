// slot_manager.rs — free/oldest по LRU (аналог slot_manager.py)

use crate::llama_client::LlamaClient;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub type GSlot = (usize, usize); // (backend_id, local_slot_id)

struct SlotState {
    permit: Arc<Semaphore>,
    last_used_ms: AtomicU64, // 0 = ещё не использовался (free)
}

pub struct SlotManager {
    states: Vec<SlotState>, // индекс = be_id * n_slots + slot
    offsets: Vec<usize>,    // смещение слотов каждого backend'а
    clients: Vec<Arc<LlamaClient>>,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl SlotManager {
    pub fn new(n_slots_per_backend: &[u32], clients: Vec<Arc<LlamaClient>>) -> Self {
        let mut states = Vec::new();
        let mut offsets = Vec::new();
        let mut offset = 0usize;
        for &n in n_slots_per_backend {
            offsets.push(offset);
            for _ in 0..n {
                states.push(SlotState {
                    permit: Arc::new(Semaphore::new(1)),
                    last_used_ms: AtomicU64::new(0),
                });
                offset += 1;
            }
        }
        tracing::info!(
            "slot_manager n_backends={} total_slots={}",
            n_slots_per_backend.len(),
            states.len()
        );
        Self {
            states,
            offsets,
            clients,
        }
    }

    fn idx(&self, g: GSlot) -> usize {
        self.offsets[g.0] + g.1
    }

    fn all_slots(&self) -> Vec<GSlot> {
        let mut out = Vec::new();
        for be_id in 0..self.offsets.len() {
            let start = self.offsets[be_id];
            let end = if be_id + 1 < self.offsets.len() {
                self.offsets[be_id + 1]
            } else {
                self.states.len()
            };
            for slot in 0..(end - start) {
                out.push((be_id, slot));
            }
        }
        out
    }

    /// Свободный слот (ещё не использовался) или самый старый по LRU.
    fn free_or_oldest(&self) -> GSlot {
        let slots = self.all_slots();
        let free: Vec<GSlot> = slots
            .iter()
            .copied()
            .filter(|g| self.states[self.idx(*g)].last_used_ms.load(Ordering::Relaxed) == 0)
            .collect();
        if let Some(g) = free.first() {
            return *g;
        }
        *slots
            .iter()
            .min_by_key(|g| self.states[self.idx(**g)].last_used_ms.load(Ordering::Relaxed))
            .unwrap()
    }

    /// Захват слота с таймаутом; при restore_key делает restore до чата.
    pub async fn acquire_for_request(
        &self,
        restore_key: Option<&str>,
        timeout: std::time::Duration,
    ) -> anyhow::Result<(GSlot, OwnedSemaphorePermit, Option<bool>)> {
        let g = self.free_or_oldest();
        let idx = self.idx(g);
        let permit = tokio::time::timeout(timeout, self.states[idx].permit.clone().acquire_owned())
            .await
            .map_err(|_| anyhow::anyhow!("acquire_timeout"))??;

        let mut restored = None;
        if let Some(key) = restore_key {
            let client = &self.clients[g.0];
            restored = Some(client.restore_slot(g.1 as i64, key).await?);
            tracing::info!(
                "restore_before_chat g={:?} key={} ok={:?}",
                g,
                &key[..key.len().min(16)],
                restored
            );
        }

        Ok((g, permit, restored))
    }

    /// Сохранение слота после запроса + обновление LRU.
    pub async fn save_after(&self, g: GSlot, key: &str) -> bool {
        let client = &self.clients[g.0];
        let ok = client.save_slot(g.1 as i64, key).await.unwrap_or(false);
        self.states[self.idx(g)].last_used_ms.store(now_ms(), Ordering::Relaxed);
        ok
    }
}