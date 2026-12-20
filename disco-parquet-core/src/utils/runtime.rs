use std::sync::OnceLock;
use tokio::runtime::Runtime;

/// The fewest worker threads the shared tokio runtime gets, however few CPUs there are.
const MIN_WORKER_THREADS: usize = 2;

/// How many worker threads the shared runtime gets by default: one per CPU, as tokio's own
/// default. Remote files are decoded on the runtime, so this is how many decode in parallel.
fn default_worker_threads() -> usize {
    std::thread::available_parallelism()
        .map_or(MIN_WORKER_THREADS, std::num::NonZeroUsize::get)
        .max(MIN_WORKER_THREADS)
}

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn build_runtime(num_threads: usize) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(num_threads)
        .enable_all()
        .build()
        .expect("failed to build tokio runtime")
}

fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| build_runtime(default_worker_threads()))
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
