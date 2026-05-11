use backon::ExponentialBuilder;
use core::time::Duration;
use std::io;

pub(crate) const NON_RETRYABLE_IO_ERRORS: [io::ErrorKind; 2] =
    [io::ErrorKind::NotFound, io::ErrorKind::PermissionDenied];

pub(crate) fn retry_builder() -> ExponentialBuilder {
    ExponentialBuilder::default()
        .with_jitter()
        .with_min_delay(Duration::from_millis(10))
        .with_max_delay(Duration::from_secs(1))
}
