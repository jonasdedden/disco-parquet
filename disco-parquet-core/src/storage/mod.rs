use crate::errors::DiscoParquetError;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreScheme};
use std::sync::{Arc, LazyLock};
use url::Url;

/// The one store every `memory://` URL resolves to.
///
/// `object_store` builds a fresh, empty `InMemory` per parsed URL, which would make `memory://`
/// useless across calls: whatever a writer put there would be gone for the next reader. Sharing
/// one store for the whole process makes it behave like a scratch filesystem instead.
static SHARED_MEMORY_STORE: LazyLock<Arc<InMemory>> = LazyLock::new(|| Arc::new(InMemory::new()));

/// A reference to a single file on a remote (object-storage) backend.
///
/// `content_length` is optional at construction time; when `None` the reader will
/// issue an extra `HEAD` call to determine the file size before opening it.
pub struct RemoteFile {
    pub store: Arc<dyn ObjectStore>,
    pub path: String,
    pub content_length: Option<u64>,
}

/// Build an object store from a URL, as the `from_url` constructors take it.
///
/// Supports every scheme `object_store` was built with: `s3://`, `gs://`, `az://`/`abfs[s]://`,
/// `http[s]://`, `file://` and `memory://`. `storage_options` are passed straight to the store's
/// builder (e.g. `aws_region`, `aws_endpoint`, `google_service_account`); credentials not given
/// there are read from the environment, as `object_store`'s builders do.
///
/// All `memory://` URLs share one process-wide in-memory store, so data written to a `memory://`
/// URL can be read back through another one.
///
/// Returns the store and the path within it that the URL points at: the object key for a file,
/// the prefix for a dataset.
pub fn store_from_url<I, K, V>(
    url: &str,
    storage_options: I,
) -> Result<(Arc<dyn ObjectStore>, Path), DiscoParquetError>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let parsed = Url::parse(url).map_err(|err| {
        DiscoParquetError::InvalidParameters(format!("Invalid URL `{url}`: {err}"))
    })?;
    if let Ok((ObjectStoreScheme::Memory, path)) = ObjectStoreScheme::parse(&parsed) {
        let store: Arc<dyn ObjectStore> = Arc::<InMemory>::clone(&SHARED_MEMORY_STORE);
        return Ok((store, path));
    }
    let (store, path) = object_store::parse_url_opts(&parsed, storage_options)?;
    Ok((Arc::from(store), path))
}

#[cfg(test)]
mod tests {
    use super::store_from_url;
    use object_store::ObjectStoreExt;
    use object_store::PutPayload;

    #[test]
    fn memory_url_round_trips() {
        let (store, path) =
            store_from_url("memory:///some/key.parquet", Vec::<(String, String)>::new()).unwrap();
        assert_eq!(path.as_ref(), "some/key.parquet");
        crate::utils::runtime::block_on(async {
            store
                .put(&path, PutPayload::from_static(b"x"))
                .await
                .unwrap();
            assert_eq!(
                store
                    .get(&path)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
                    .as_ref(),
                b"x"
            );
        });
    }

    #[test]
    fn memory_urls_share_one_store() {
        let (writer_store, path) =
            store_from_url("memory:///shared/key", Vec::<(String, String)>::new()).unwrap();
        let (reader_store, _) =
            store_from_url("memory:///shared/key", Vec::<(String, String)>::new()).unwrap();
        crate::utils::runtime::block_on(async {
            writer_store
                .put(&path, PutPayload::from_static(b"y"))
                .await
                .unwrap();
            assert!(reader_store.head(&path).await.is_ok());
        });
    }

    #[test]
    fn s3_url_takes_storage_options() {
        let (_, path) = store_from_url(
            "s3://bucket/prefix/",
            [
                ("aws_region", "eu-west-1"),
                ("aws_access_key_id", "k"),
                ("aws_secret_access_key", "s"),
            ],
        )
        .unwrap();
        assert_eq!(path.as_ref(), "prefix");
    }

    #[test]
    fn invalid_url_is_a_parameter_error() {
        assert!(store_from_url("not a url", Vec::<(String, String)>::new()).is_err());
    }
}
