use backon::ExponentialBuilder;
use core::time::Duration;
use std::io;

pub(crate) fn retry_store_error(error: &crate::errors::DiscoParquetError) -> bool {
    matches!(error, crate::errors::DiscoParquetError::ObjectStoreError(err)
        if !matches!(err, object_store::Error::NotFound { .. } | object_store::Error::PermissionDenied { .. }))
}

pub(crate) const NON_RETRYABLE_IO_ERRORS: [io::ErrorKind; 2] =
    [io::ErrorKind::NotFound, io::ErrorKind::PermissionDenied];

pub(crate) fn retry_builder() -> ExponentialBuilder {
    ExponentialBuilder::default()
        .with_jitter()
        .with_min_delay(Duration::from_millis(10))
        .with_max_delay(Duration::from_secs(1))
}
