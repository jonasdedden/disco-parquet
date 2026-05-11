use object_store::ObjectStore;
use std::sync::Arc;

/// A reference to a single file on a remote (object-storage) backend.
///
/// `content_length` is optional at construction time; when `None` the reader will
/// issue an extra `HEAD` call to determine the file size before opening it.
pub struct RemoteFile {
    pub store: Arc<dyn ObjectStore>,
    pub path: String,
    pub content_length: Option<u64>,
}
