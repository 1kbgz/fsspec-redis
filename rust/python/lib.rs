use ::fsspec_redis::{Entry, RedisFactory, RedisFs, View};
use fsspec_rs::{FileInfo, FileSystem, FsError, FsOptions};
use pyo3::exceptions::{
    PyFileExistsError, PyFileNotFoundError, PyNotImplementedError, PyOSError, PyPermissionError,
    PyRuntimeError, PyValueError,
};
use pyo3::prelude::*;

fn error(e: FsError) -> PyErr {
    let text = e.to_string();
    match e {
        FsError::NotFound(_) => PyFileNotFoundError::new_err(text),
        FsError::AlreadyExists(_) => PyFileExistsError::new_err(text),
        FsError::PermissionDenied(_) => PyPermissionError::new_err(text),
        FsError::InvalidArgument(_) => PyValueError::new_err(text),
        FsError::NotSupported(_) => PyNotImplementedError::new_err(text),
        _ => PyOSError::new_err(text),
    }
}

fn metadata(i: FileInfo) -> (String, u64, bool) {
    let dir = i.is_dir();
    (i.name, i.size, dir)
}

#[pyclass]
struct RustRedis(RedisFs);
#[pymethods]
impl RustRedis {
    #[new]
    fn new(stream: bool, scope: &str, options: FsOptions) -> PyResult<Self> {
        let view = if stream { View::Streams } else { View::Keys };
        RedisFs::new(view, scope, &options).map(Self).map_err(error)
    }
    fn get(&self, py: Python<'_>, key: &str) -> PyResult<Vec<u8>> {
        py.detach(|| self.0.bytes(key)).map_err(error)
    }
    fn put(&self, py: Python<'_>, key: &str, data: &[u8], exclusive: bool) -> PyResult<()> {
        py.detach(|| self.0.put(key, data, exclusive))
            .map_err(error)
    }
    fn remove(&self, py: Python<'_>, key: &str) -> PyResult<()> {
        py.detach(|| self.0.rm_file(key)).map_err(error)
    }
    fn info(&self, py: Python<'_>, key: &str) -> PyResult<(String, u64, bool)> {
        py.detach(|| self.0.info(key)).map(metadata).map_err(error)
    }
    fn ls(&self, py: Python<'_>, key: &str, detail: bool) -> PyResult<Vec<(String, u64, bool)>> {
        py.detach(|| self.0.ls(key, detail))
            .map(|rows| rows.into_iter().map(metadata).collect())
            .map_err(error)
    }
    #[pyo3(signature=(key,after,count))]
    fn entries(
        &self,
        py: Python<'_>,
        key: &str,
        after: Option<&str>,
        count: usize,
    ) -> PyResult<Vec<Entry>> {
        py.detach(|| self.0.entries(key, after, count))
            .map_err(error)
    }
}

#[pymodule]
fn fsspec_redis(m: &Bound<'_, PyModule>) -> PyResult<()> {
    #[cfg(feature = "capi")]
    fsspec_sys::use_shared_registry();
    for view in [View::Keys, View::Streams] {
        fsspec_rs::try_register_filesystem(view.protocol(), RedisFactory(view))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    }
    m.add_class::<RustRedis>()
}
