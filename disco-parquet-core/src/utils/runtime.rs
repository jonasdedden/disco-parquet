use std::sync::OnceLock;
use tokio::runtime::Runtime;

/// Minimum number of worker threads for the shared tokio runtime.
const MIN_WORKER_THREADS: usize = 2;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn build_runtime(num_threads: usize) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(num_threads)
        .enable_all()
        .build()
        .expect("failed to build tokio runtime")
}

/// Initialize the shared runtime with at least `min_worker_threads` worker threads.
///
/// Must be called before any other runtime use. The runtime is sized once and never
/// resized — if it was already initialized (e.g. by a prior `block_on` call) with fewer
/// threads than requested, this is logged but the original runtime will be returned.
pub fn init_runtime(min_worker_threads: usize) {
    let required = min_worker_threads.max(MIN_WORKER_THREADS);
    let rt = RUNTIME.get_or_init(|| build_runtime(required));
    let actual = rt.metrics().num_workers();
    if actual < required {
        log::debug!(
            "Shared tokio runtime already initialized with {actual} worker threads, \
             but {required} were requested now."
        );
    }
}

fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| build_runtime(MIN_WORKER_THREADS))
}

pub fn runtime_handle() -> tokio::runtime::Handle {
    runtime().handle().clone()
}

pub fn num_runtime_workers() -> usize {
    runtime().metrics().num_workers()
}

/// Run a future to completion on the shared multi-threaded tokio runtime.
///
/// When called from within an existing tokio context (e.g. nested `block_on` calls),
/// `block_in_place` is used to evacuate other tasks off the current thread before
/// blocking, avoiding the "Cannot start a runtime from within a runtime" panic.
/// This requires a multi-threaded runtime, which is always the case here.
pub fn block_on<F: std::future::Future>(future: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => tokio::task::block_in_place(|| handle.block_on(future)),
        Err(_) => runtime().block_on(future),
    }
}
