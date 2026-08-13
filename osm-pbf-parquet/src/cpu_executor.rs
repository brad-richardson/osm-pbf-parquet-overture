//! One process-wide executor for synchronous CPU work in the geometry path.
//!
//! Tokio remains the async I/O and orchestration runtime. PBF decode, Parquet
//! encode/compression, way construction, and relation topology all run on this
//! one Rayon pool. The production CLI runs its single-thread Tokio reactor and
//! ordered coordinator inside one Rayon worker, so `--worker-threads=N` bounds
//! the coordinator plus background CPU work to N threads total.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use futures::channel::oneshot;

/// Tokio threads used only to drive async I/O and orchestration futures.
pub const TOKIO_RUNTIME_THREADS: usize = 1;
/// Tokio's blocking pool remains available to object-store filesystem and DNS
/// internals. Geometry-owned CPU work never uses it.
pub const TOKIO_IO_BLOCKING_THREADS: usize = 2;

#[derive(Clone, Copy, Debug)]
pub enum CpuTaskClass {
    Decode,
    Parquet,
}

impl CpuTaskClass {
    const fn index(self) -> usize {
        match self {
            Self::Decode => 0,
            Self::Parquet => 1,
        }
    }
}

const OWNED_TASK_CLASSES: usize = 2;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CpuTaskClassStats {
    pub tasks: u64,
    /// Sum of time spent queued across all jobs in this class.
    pub queue_micros: u64,
    /// Sum of execution time across all jobs in this class.
    pub run_micros: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CpuExecutorStats {
    pub worker_threads: usize,
    /// Peak simultaneously running owned decode/Parquet jobs. Borrowed Rayon
    /// fork/join work uses the same worker set but is not counted as an owned
    /// job; all work on this executor shares `worker_threads` workers.
    pub peak_owned_tasks: usize,
    pub decode: CpuTaskClassStats,
    pub parquet: CpuTaskClassStats,
}

#[derive(Debug, thiserror::Error)]
pub enum CpuExecutorError {
    #[error("CPU executor worker count must be greater than zero")]
    ZeroWorkers,
    #[error("CPU executor dropped a task before returning its result")]
    Cancelled,
    #[error("could not build CPU executor: {0}")]
    Build(String),
    #[error("CPU task panicked: {0}")]
    Panicked(String),
}

#[derive(Debug, Default)]
struct ClassCounters {
    tasks: AtomicU64,
    queue_micros: AtomicU64,
    run_micros: AtomicU64,
}

impl ClassCounters {
    fn snapshot(&self) -> CpuTaskClassStats {
        CpuTaskClassStats {
            tasks: self.tasks.load(Ordering::Relaxed),
            queue_micros: self.queue_micros.load(Ordering::Relaxed),
            run_micros: self.run_micros.load(Ordering::Relaxed),
        }
    }
}

struct CpuExecutorInner {
    pool: rayon::ThreadPool,
    active_owned_tasks: AtomicUsize,
    peak_owned_tasks: AtomicUsize,
    classes: [ClassCounters; OWNED_TASK_CLASSES],
}

/// Cloneable handle to the geometry process's only CPU worker pool.
#[derive(Clone)]
pub struct CpuExecutor {
    inner: Arc<CpuExecutorInner>,
}

impl std::fmt::Debug for CpuExecutor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CpuExecutor")
            .field("worker_threads", &self.worker_threads())
            .finish_non_exhaustive()
    }
}

impl CpuExecutor {
    pub fn new(worker_threads: usize) -> Result<Self, CpuExecutorError> {
        if worker_threads == 0 {
            return Err(CpuExecutorError::ZeroWorkers);
        }
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(worker_threads)
            .thread_name(|index| format!("geometry-cpu-{index}"))
            .build()
            .map_err(|error| CpuExecutorError::Build(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(CpuExecutorInner {
                pool,
                active_owned_tasks: AtomicUsize::new(0),
                peak_owned_tasks: AtomicUsize::new(0),
                classes: std::array::from_fn(|_| ClassCounters::default()),
            }),
        })
    }

    pub fn worker_threads(&self) -> usize {
        self.inner.pool.current_num_threads()
    }

    /// Borrow the shared pool for scoped fork/join over decoded PBF or mmap
    /// views. Owned jobs submitted with [`Self::run`] execute on this exact
    /// same pool.
    pub fn pool(&self) -> &rayon::ThreadPool {
        &self.inner.pool
    }

    /// Run one owned CPU job without blocking Tokio's async runtime.
    pub async fn run<T, F>(&self, class: CpuTaskClass, operation: F) -> Result<T, CpuExecutorError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        // The CLI hosts Tokio on one worker from this pool. At width one there
        // is no second worker to receive a spawned job, so run inline rather
        // than awaiting work that only this same thread could execute.
        if self.worker_threads() == 1 && self.inner.pool.current_thread_index().is_some() {
            let counters = &self.inner.classes[class.index()];
            counters.tasks.fetch_add(1, Ordering::Relaxed);
            let active = self
                .inner
                .active_owned_tasks
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            self.inner
                .peak_owned_tasks
                .fetch_max(active, Ordering::Relaxed);
            let started = Instant::now();
            let result = catch_unwind(AssertUnwindSafe(operation))
                .map_err(|payload| CpuExecutorError::Panicked(panic_message(payload)));
            counters
                .run_micros
                .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
            self.inner
                .active_owned_tasks
                .fetch_sub(1, Ordering::Relaxed);
            return result;
        }

        let (sender, receiver) = oneshot::channel();
        let inner = Arc::clone(&self.inner);
        let submitted = Instant::now();
        self.inner.pool.spawn_fifo(move || {
            let counters = &inner.classes[class.index()];
            counters.tasks.fetch_add(1, Ordering::Relaxed);
            counters
                .queue_micros
                .fetch_add(submitted.elapsed().as_micros() as u64, Ordering::Relaxed);
            let active = inner.active_owned_tasks.fetch_add(1, Ordering::Relaxed) + 1;
            inner.peak_owned_tasks.fetch_max(active, Ordering::Relaxed);
            let started = Instant::now();
            let result = catch_unwind(AssertUnwindSafe(operation))
                .map_err(|payload| CpuExecutorError::Panicked(panic_message(payload)));
            counters
                .run_micros
                .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
            inner.active_owned_tasks.fetch_sub(1, Ordering::Relaxed);
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| CpuExecutorError::Cancelled)?
    }

    pub fn stats(&self) -> CpuExecutorStats {
        CpuExecutorStats {
            worker_threads: self.worker_threads(),
            peak_owned_tasks: self.inner.peak_owned_tasks.load(Ordering::Relaxed),
            decode: self.inner.classes[CpuTaskClass::Decode.index()].snapshot(),
            parquet: self.inner.classes[CpuTaskClass::Parquet.index()].snapshot(),
        }
    }
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::future::join_all;
    use rayon::prelude::*;

    use super::*;

    #[test]
    fn owned_jobs_share_one_hard_worker_ceiling() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let executor = CpuExecutor::new(2).unwrap();
            let active = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let jobs = (0..12)
                .map(|index| {
                    let executor = executor.clone();
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    async move {
                        executor
                            .run(
                                if index % 2 == 0 {
                                    CpuTaskClass::Decode
                                } else {
                                    CpuTaskClass::Parquet
                                },
                                move || {
                                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                                    peak.fetch_max(now, Ordering::SeqCst);
                                    std::thread::sleep(Duration::from_millis(10));
                                    active.fetch_sub(1, Ordering::SeqCst);
                                },
                            )
                            .await
                            .unwrap();
                    }
                })
                .collect::<Vec<_>>();
            join_all(jobs).await;

            assert_eq!(peak.load(Ordering::SeqCst), 2);
            let stats = executor.stats();
            assert_eq!(stats.worker_threads, 2);
            assert_eq!(stats.peak_owned_tasks, 2);
            assert_eq!(stats.decode.tasks, 6);
            assert_eq!(stats.parquet.tasks, 6);
        });
    }

    #[test]
    fn panic_is_returned_to_the_async_caller() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let error = runtime
            .block_on(
                CpuExecutor::new(1)
                    .unwrap()
                    .run(CpuTaskClass::Decode, || panic!("decode exploded")),
            )
            .unwrap_err();
        assert!(error.to_string().contains("decode exploded"));
    }

    #[test]
    fn width_one_coordinator_runs_owned_work_inline() {
        let executor = CpuExecutor::new(1).unwrap();
        let driver_executor = executor.clone();
        executor.pool().install(|| {
            assert_eq!(driver_executor.pool().current_thread_index(), Some(0));
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let current = std::thread::current().id();
            let observed = runtime
                .block_on(driver_executor.run(CpuTaskClass::Decode, || std::thread::current().id()))
                .unwrap();
            assert_eq!(observed, current);
            assert_eq!(driver_executor.stats().peak_owned_tasks, 1);
        });
    }

    #[test]
    fn borrowed_and_owned_work_share_the_configured_worker_set() {
        let executor = CpuExecutor::new(2).unwrap();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let thread_names = Arc::new(Mutex::new(HashSet::new()));

        let borrowed_executor = executor.clone();
        let borrowed_active = Arc::clone(&active);
        let borrowed_peak = Arc::clone(&peak);
        let borrowed_names = Arc::clone(&thread_names);
        let borrowed = std::thread::spawn(move || {
            borrowed_executor.pool().install(|| {
                (0..32usize).into_par_iter().for_each(|_| {
                    observe_pool_work(&borrowed_active, &borrowed_peak, &borrowed_names);
                });
            });
        });

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let jobs = (0..32)
                .map(|_| {
                    let executor = executor.clone();
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    let thread_names = Arc::clone(&thread_names);
                    async move {
                        executor
                            .run(CpuTaskClass::Decode, move || {
                                observe_pool_work(&active, &peak, &thread_names);
                            })
                            .await
                            .unwrap();
                    }
                })
                .collect::<Vec<_>>();
            join_all(jobs).await;
        });
        borrowed.join().unwrap();

        assert_eq!(peak.load(Ordering::SeqCst), 2);
        let names = thread_names.lock().unwrap();
        assert_eq!(names.len(), 2);
        assert!(names.iter().all(|name| name.starts_with("geometry-cpu-")));
    }

    fn observe_pool_work(
        active: &AtomicUsize,
        peak: &AtomicUsize,
        thread_names: &Mutex<HashSet<String>>,
    ) {
        let thread_name = std::thread::current()
            .name()
            .unwrap_or("unnamed")
            .to_owned();
        thread_names.lock().unwrap().insert(thread_name);
        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(2));
        active.fetch_sub(1, Ordering::SeqCst);
    }
}
