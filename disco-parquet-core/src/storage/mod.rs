use crate::errors::DiscoParquetError;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreScheme};
use std::sync::{Arc, LazyLock, Mutex};
use url::Url;

/// The one store every `memory://` URL resolves to.
///
/// `object_store` builds a fresh, empty `InMemory` per parsed URL, which would make `memory://`
/// useless across calls: whatever a writer put there would be gone for the next reader. Sharing
/// one store for the whole process makes it behave like a scratch filesystem instead.
static SHARED_MEMORY_STORE: LazyLock<Arc<InMemory>> = LazyLock::new(|| Arc::new(InMemory::new()));

/// The process (a forked child can't share its parent's connections), the URL up to the path (for
/// `https://` up to the first directory, which can be the bucket) and the options a store is built
/// from.
type StoreKey = (u32, String, Vec<(String, String)>);

/// The [`MAX_STORES`] stores built last. Building one reads every system certificate, and a new one
/// has no connections yet, so the next file of a bucket reuses the store of the previous one.
static STORES: Mutex<Vec<(StoreKey, Arc<dyn ObjectStore>)>> = Mutex::new(Vec::new());
const MAX_STORES: usize = 16;

/// A single file on a remote (object-storage) backend.
#[derive(Clone, Debug)]
pub struct RemoteFile {
    pub store: Arc<dyn ObjectStore>,
    pub path: Path,
}

/// Whether `source` is a URL (`scheme://...`) rather than a local path.
///
/// A scheme needs at least two characters, so a Windows path like `C://data` stays a path.
pub fn is_url(source: &str) -> bool {
    source.split_once("://").is_some_and(|(scheme, _)| {
        scheme.len() >= 2
            && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    })
}

/// The full key of `name` in a store, for a dataset under `prefix`.
///
/// Names are relative to the dataset, as files are named locally. Only a name starting with `/`
/// is taken from the root of the store instead, as an absolute path is locally.
pub fn resolve_key(prefix: &str, name: &str) -> String {
    match name.strip_prefix('/') {
        Some(from_root) => from_root.to_owned(),
        None if prefix.is_empty() => name.to_owned(),
        None => format!("{}/{name}", prefix.trim_end_matches('/')),
    }
}

/// The name of the full `key` as [`resolve_key`] takes it: relative to `prefix` if it is under
/// it, otherwise from the root of the store.
pub fn relative_key(prefix: &str, key: &str) -> String {
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        return key.to_owned();
    }
    match key
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_prefix('/'))
    {
        Some(relative) => relative.to_owned(),
        None => format!("/{key}"),
    }
}

/// Build an object store from a URL, as the constructors take it.
///
/// Supports every scheme `object_store` was built with: `s3://`, `gs://`, `az://`/`abfs[s]://`,
/// `http[s]://`, `file://` and `memory://`. `storage_options` are passed straight to the store's
/// builder (e.g. `aws_region`, `aws_endpoint`, `google_service_account`); credentials not given
/// there are read from the environment variables starting with `AWS_`, `AZURE_` and `GOOGLE_`.
///
/// The same host, options and environment give the same store, and with it its open connections.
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
    let mut explicit: Vec<(String, String)> = storage_options
        .into_iter()
        .map(|(key, value)| (key.as_ref().to_ascii_lowercase(), value.into()))
        .collect();
    explicit.sort_unstable();
    let own_key = explicit
        .iter()
        .any(|(key, _)| key.ends_with("access_key_id"));
    // `parse_url_opts` does not look at the environment itself. The last value of an option wins.
    let options: Vec<(String, String)> = std::env::vars_os()
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
        .filter(|(key, _)| {
            let prefixes = ["AWS_", "AZURE_", "GOOGLE_"];
            prefixes.iter().any(|prefix| key.starts_with(prefix))
                // The token belongs to the environment's key, not to one passed explicitly.
                && !(own_key && key == "AWS_SESSION_TOKEN")
        })
        .chain(explicit)
        .collect();

    let mut root = parsed[..url::Position::BeforePath].to_owned();
    if parsed.scheme() == "https" {
        root.extend(parsed.path_segments().and_then(|mut path| path.next()));
    }
    let key = (std::process::id(), root, options);
    if let Some((_, store)) = STORES.lock()?.iter().find(|(cached, _)| *cached == key) {
        let (_, path) = ObjectStoreScheme::parse(&parsed).map_err(object_store::Error::from)?;
        return Ok((Arc::clone(store), path));
    }
    // Built without holding the lock: building logs, which can wait for Python's GIL, whose holder
    // may be waiting for the lock.
    let (store, path) = object_store::parse_url_opts(&parsed, key.2.iter().cloned())?;
    let store: Arc<dyn ObjectStore> = Arc::from(store);
    let mut stores = STORES.lock()?;
    if stores.len() == MAX_STORES {
        stores.remove(0);
    }
    stores.push((key, Arc::clone(&store)));
    Ok((store, path))
}

#[cfg(test)]
mod tests {
    use super::{is_url, relative_key, resolve_key, store_from_url};
    use std::sync::Arc;

    #[test]
    fn urls_and_paths() {
        assert!(is_url("s3://bucket/key"));
        assert!(is_url("file:///data/ds"));
        assert!(is_url("memory:///x"));
        assert!(is_url("abfss://container@account.dfs.core.windows.net/x"));
        assert!(!is_url("/data/ds"));
        assert!(!is_url("relative/ds"));
        assert!(!is_url("C://data"));
        assert!(!is_url("C:\\data"));
        assert!(!is_url("1x://data"));
    }

    #[test]
    fn keys_relative_to_the_dataset_by_default() {
        assert_eq!(resolve_key("ds", "part-1.parquet"), "ds/part-1.parquet");
        assert_eq!(
            resolve_key("ds/", "sub/part-1.parquet"),
            "ds/sub/part-1.parquet"
        );
        assert_eq!(resolve_key("ds", "/other/_metadata"), "other/_metadata");
        assert_eq!(resolve_key("", "part-1.parquet"), "part-1.parquet");
        assert_eq!(
            relative_key("ds/", "ds/sub/part-1.parquet"),
            "sub/part-1.parquet"
        );
        assert_eq!(
            relative_key("ds", "dsx/part-1.parquet"),
            "/dsx/part-1.parquet"
        );
        assert_eq!(relative_key("", "part-1.parquet"), "part-1.parquet");
    }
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
    fn stores_are_shared_per_bucket_and_options() {
        let open = |url: &str, region: &str| store_from_url(url, [("aws_region", region)]).unwrap();
        let (first, _) = open("s3://shared-a/x", "eu-west-1");
        let (second, path) = open("s3://shared-a/y%20z", "eu-west-1");
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(path.as_ref(), "y z");
        for (url, region) in [
            ("s3://shared-b/x", "eu-west-1"),
            ("s3://shared-a/x", "eu-west-2"),
        ] {
            assert!(!Arc::ptr_eq(&first, &open(url, region).0));
        }
        // The bucket is part of the path here.
        let (a, _) = open("https://s3.eu-west-1.amazonaws.com/a/x", "eu-west-1");
        let (b, _) = open("https://s3.eu-west-1.amazonaws.com/b/x", "eu-west-1");
        assert!(!Arc::ptr_eq(&a, &b));
    }

    #[test]
    fn invalid_url_is_a_parameter_error() {
        assert!(store_from_url("not a url", Vec::<(String, String)>::new()).is_err());
    }
}
