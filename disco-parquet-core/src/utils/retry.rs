use crate::errors::DiscoParquetError;
use backon::{ExponentialBuilder, Retryable};
use core::time::Duration;
use object_store::Error;

/// Run `request`, and again with increasing delays if the store fails in a way that may pass.
pub(crate) async fn retry<T, F: Future<Output = Result<T, DiscoParquetError>>>(
    request: impl FnMut() -> F,
) -> Result<T, DiscoParquetError> {
    let delays = ExponentialBuilder::default()
        .with_jitter()
        .with_min_delay(Duration::from_millis(10))
        .with_max_delay(Duration::from_secs(1));
    request
        .retry(delays)
        .when(|error| {
            matches!(error, DiscoParquetError::ObjectStoreError(err)
                if !matches!(err, Error::NotFound { .. } | Error::PermissionDenied { .. }))
        })
        .await
}
