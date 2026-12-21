use std::sync::OnceLock;
use tokio::runtime::Runtime;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
static IDLE_HOOK: OnceLock<fn()> = OnceLock::new();

/// Set what a thread of the runtime runs when it runs out of work: the Python bindings return the
/// memory the thread's allocator heap holds freed, which would otherwise stay with the idle
/// thread. Takes effect only if set before the runtime is first used.
pub fn set_idle_hook(hook: fn()) {
    let _ = IDLE_HOOK.set(hook);
}

fn idle() {
    if let Some(hook) = IDLE_HOOK.get() {
        hook();
    }
}

/// The shared runtime, with tokio's default of one worker thread per CPU, or as many as the
/// `TOKIO_WORKER_THREADS` environment variable says. Remote files are decoded on it, so this is
/// how many decode in parallel.
fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .on_thread_park(idle)
            .enable_all()
            .build()
            .expect("failed to build tokio runtime")
    })
}

pub fn runtime_handle() -> tokio::runtime::Handle {
    runtime().handle().clone()
}

/// Run blocking `work` on the runtime's blocking pool, then let the thread return its freed
/// memory, see [`set_idle_hook`].
pub fn spawn_blocking<R: Send + 'static>(
    work: impl FnOnce() -> R + Send + 'static,
) -> tokio::task::JoinHandle<R> {
    runtime().spawn_blocking(move || {
        let result = work();
        idle();
        result
    })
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
