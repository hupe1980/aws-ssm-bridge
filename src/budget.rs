//! Shared byte accounting for the lifetime of a logical session.
use crate::{Error, Result};
use bytes::Bytes;
use std::sync::{
    atomic::{AtomicUsize, Ordering::Relaxed},
    Arc,
};

/// Snapshot of bytes held by session queues. Excludes buffers returned to the caller.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BufferStats {
    /// Current charge, including pending writes, shared output and reordering.
    pub retained: usize,
    /// Largest simultaneous charge since opening.
    pub peak: usize,
    /// Number of refused reservations.
    pub refused: usize,
}

#[derive(Debug)]
pub(crate) struct Budget {
    limit: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
    refused: AtomicUsize,
}

impl Budget {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: 0.into(),
            peak: 0.into(),
            refused: 0.into(),
        })
    }

    pub(crate) fn stats(&self) -> BufferStats {
        BufferStats {
            retained: self.used.load(Relaxed),
            peak: self.peak.load(Relaxed),
            refused: self.refused.load(Relaxed),
        }
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Charge> {
        let mut old = self.used.load(Relaxed);
        loop {
            if bytes > self.limit - old {
                self.refused.fetch_add(1, Relaxed);
                return Err(Error::Config(
                    "session byte budget exhausted; drain output or reduce pending writes".into(),
                ));
            }
            match self
                .used
                .compare_exchange_weak(old, old + bytes, Relaxed, Relaxed)
            {
                Ok(_) => {
                    self.peak.fetch_max(old + bytes, Relaxed);
                    return Ok(Charge {
                        budget: self.clone(),
                        bytes,
                    });
                }
                Err(current) => old = current,
            }
        }
    }

    // Shared between the writer queue and retransmit queue until the last clone drops.
    pub(crate) fn track(self: &Arc<Self>, data: Bytes) -> Result<Bytes> {
        let charge = self.reserve(data.len())?;
        Ok(charge.track(data))
    }

    pub(crate) fn copy(self: &Arc<Self>, data: &[u8]) -> Result<Bytes> {
        let charge = self.reserve(data.len())?;
        Ok(charge.track(Bytes::copy_from_slice(data)))
    }
}

impl Charge {
    fn track(self, data: Bytes) -> Bytes {
        struct Tracked {
            data: Bytes,
            _charge: Charge,
        }
        impl AsRef<[u8]> for Tracked {
            fn as_ref(&self) -> &[u8] {
                &self.data
            }
        }
        Bytes::from_owner(Tracked {
            data,
            _charge: self,
        })
    }
}

#[derive(Debug)]
pub(crate) struct Charge {
    budget: Arc<Budget>,
    bytes: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Relaxed);
    }
}
