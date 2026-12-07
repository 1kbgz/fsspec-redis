use std::time::Duration;

use ::fsspec_redis::{ClaimPage, Entry, RedisConsumer, RedisFactory, RedisFs, View};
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
    fn append_entry(
        &self,
        py: Python<'_>,
        key: &str,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> PyResult<String> {
        py.detach(|| self.0.append_entry(key, &fields))
            .map_err(error)
    }
    fn create_group(&self, py: Python<'_>, key: &str, group: &str, start: &str) -> PyResult<bool> {
        py.detach(|| self.0.create_group(key, group, start))
            .map_err(error)
    }
    fn consumer(&self, key: &str, group: &str, name: &str) -> PyResult<PyRedisConsumer> {
        self.0
            .consumer(key, group, name)
            .map(PyRedisConsumer)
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

/// A worker bound to one Redis stream and consumer group.
#[pyclass(name = "RedisConsumer", module = "fsspec_redis")]
struct PyRedisConsumer(RedisConsumer);

#[pymethods]
impl PyRedisConsumer {
    /// Return new deliveries immediately. Each ID remains pending until acknowledged.
    #[pyo3(signature=(*, count=100))]
    fn read(&self, py: Python<'_>, count: usize) -> PyResult<Vec<Entry>> {
        py.detach(|| self.0.read(count)).map_err(error)
    }
    /// Return the next cursor, reclaimed entries and deleted IDs. min_idle is in seconds.
    #[pyo3(signature=(*, min_idle, start="0-0", count=100))]
    fn reclaim(
        &self,
        py: Python<'_>,
        min_idle: f64,
        start: &str,
        count: usize,
    ) -> PyResult<ClaimPage> {
        let idle = Duration::try_from_secs_f64(min_idle).map_err(|_| {
            PyValueError::new_err("min_idle must be finite, nonnegative and in range")
        })?;
        py.detach(|| self.0.reclaim(idle, start, count))
            .map_err(error)
    }
    /// Acknowledge a processed ID. Return true if it was pending in this group.
    fn ack(&self, py: Python<'_>, id: &str) -> PyResult<bool> {
        py.detach(|| self.0.ack(id)).map_err(error)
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
    m.add_class::<PyRedisConsumer>()?;
    m.add_class::<RustRedis>()
}
