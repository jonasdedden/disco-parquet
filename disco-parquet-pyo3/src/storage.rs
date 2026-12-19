use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use pyo3::{PyResult, pyclass, pymethods};
use std::sync::Arc;

use crate::errors::IntoPyResult;

/// S3-compatible storage configuration.
///
/// Credentials can be provided explicitly or picked up from the environment
/// (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN).
///
/// Args:
///     bucket: The S3 bucket name.
///     region: AWS region, e.g. `"eu-west-1"`. Falls back to `AWS_REGION` env var.
///     endpoint: Optional custom endpoint URL (for MinIO or other S3-compatible stores).
///     access_key_id: Optional AWS access key.  Falls back to `AWS_ACCESS_KEY_ID`.
///     secret_access_key: Optional AWS secret key.  Falls back to `AWS_SECRET_ACCESS_KEY`.
#[pyclass(from_py_object, module = "disco.parquet")]
#[pyo3(name = "S3Config")]
#[derive(Clone)]
pub struct PyS3Config {
    pub bucket: String,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
}

#[pymethods]
impl PyS3Config {
    #[new]
    #[pyo3(signature = (bucket, region=None, endpoint=None, access_key_id=None, secret_access_key=None))]
    pub fn new(
        bucket: String,
        region: Option<String>,
        endpoint: Option<String>,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
    ) -> Self {
        Self {
            bucket,
            region,
            endpoint,
            access_key_id,
            secret_access_key,
        }
    }
}

impl PyS3Config {
    pub fn build_store(&self) -> PyResult<Arc<dyn ObjectStore>> {
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(&self.bucket);
        if let Some(region) = &self.region {
            builder = builder.with_region(region);
        }
        if let Some(endpoint) = &self.endpoint {
            builder = builder
                .with_endpoint(endpoint)
                .with_virtual_hosted_style_request(false);
            if endpoint.starts_with("http://") {
                builder = builder.with_allow_http(true);
            }
        }
        if let Some(key_id) = &self.access_key_id {
            builder = builder.with_access_key_id(key_id);
        }
        if let Some(secret) = &self.secret_access_key {
            builder = builder.with_secret_access_key(secret);
        }
        builder
            .build()
            .map(|s| Arc::new(s) as Arc<dyn ObjectStore>)
            .map_err(disco_parquet_core::errors::DiscoParquetError::from)
            .into_py()
    }
}
