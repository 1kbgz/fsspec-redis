//! Redis string keys as byte objects and Redis Streams with explicit consumer groups.
mod file;
mod stream;
use std::collections::BTreeMap;
use std::sync::Arc;
pub use stream::{ClaimPage, RedisConsumer};

use base64::{engine::general_purpose::STANDARD, Engine};
use fsspec_rs::{
    FileInfo, FileSystem, FilesystemFactory, FsError, FsFile, FsOptions, FsResult, OpenMode,
    OpenOptions, SharedFileSystem,
};
use redis::{Client, Connection, RedisError};
use url::Url;

const STREAM_PAGE: &str = "
if redis.call('EXISTS', KEYS[1]) == 0 then return false end
return redis.call('XRANGE', KEYS[1], ARGV[1], '+', 'COUNT', ARGV[2])";
const STRING_SIZE: &str = "
if redis.call('TYPE', KEYS[1]).ok == 'string' then return redis.call('STRLEN', KEYS[1]) end
return false";
const DELETE_STRING: &str = "
if redis.call('TYPE', KEYS[1]).ok == 'string' then return redis.call('DEL', KEYS[1]) end
return 0";
const WRITE_STRING: &str = "
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'string' then return redis.error_reply('WRONGTYPE expected a string') end
return redis.call('SET', KEYS[1], ARGV[1])";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum View {
    Keys,
    Streams,
}

impl View {
    pub fn protocol(self) -> &'static str {
        match self {
            Self::Keys => "redis+kv",
            Self::Streams => "redis+stream",
        }
    }
    fn redis_type(self) -> &'static str {
        match self {
            Self::Keys => "string",
            Self::Streams => "stream",
        }
    }
}

pub struct RedisFactory(pub View);

impl RedisFactory {
    /// Describes string-valued options for this view. The endpoint comes from the URL.
    pub fn storage_options_schema(&self) -> &'static str {
        match self.0 {
            View::Keys => include_str!("../schemas/redis-kv.json"),
            View::Streams => include_str!("../schemas/redis-stream.json"),
        }
    }
}

/// The authority and database identify a separate filesystem instance.
pub fn scope(path: &str) -> &str {
    path.match_indices('/')
        .nth(1)
        .map_or(path, |(i, _)| &path[..i])
}

impl FilesystemFactory for RedisFactory {
    fn instance_scope(&self, path: &str) -> String {
        scope(path).to_owned()
    }
    fn create(&self, path: &str, options: &FsOptions) -> FsResult<SharedFileSystem> {
        Ok(Arc::new(RedisFs::new(self.0, scope(path), options)?))
    }
}

fn invalid(msg: &str) -> FsError {
    FsError::InvalidArgument(msg.to_owned())
}

fn error(e: RedisError) -> FsError {
    match e.code() {
        Some("NOAUTH" | "NOPERM" | "WRONGPASS") => FsError::PermissionDenied(e.to_string()),
        Some("NOGROUP") => FsError::NotFound(e.to_string()),
        Some("WRONGTYPE") => invalid("Redis key has a different type"),
        _ => FsError::IoError(std::io::Error::other(e)),
    }
}

#[derive(Clone)]
pub struct RedisFs {
    client: Client,
    scope: String,
    view: View,
    after: Option<String>,
    count: usize,
}

pub type Entry = (String, Vec<(Vec<u8>, Vec<u8>)>);

impl RedisFs {
    pub fn new(view: View, scope: &str, options: &FsOptions) -> FsResult<Self> {
        let (host, db) = scope
            .split_once('/')
            .ok_or_else(|| invalid("expected host[:port]/database"))?;
        if host.is_empty()
            || host.contains(['@', '#', '?', '\\'])
            || db.is_empty()
            || !db.bytes().all(|n| n.is_ascii_digit())
        {
            return Err(invalid(
                "expected host[:port]/database; pass credentials as storage options",
            ));
        }
        for key in options.keys() {
            if !matches!(key.as_str(), "tls" | "username" | "password")
                && !(view == View::Streams && matches!(key.as_str(), "after" | "count"))
            {
                return Err(invalid("unknown Redis storage option"));
            }
        }
        let scheme = match options.get("tls").map(String::as_str) {
            None | Some("false") => "redis",
            Some("true") => "rediss",
            _ => return Err(invalid("tls must be true or false")),
        };
        let mut url = Url::parse(&format!("{scheme}://{host}/{db}"))
            .map_err(|_| invalid("invalid Redis address"))?;
        if let Some(user) = options.get("username") {
            url.set_username(user)
                .map_err(|_| invalid("invalid username"))?;
        }
        if let Some(pass) = options.get("password") {
            url.set_password(Some(pass))
                .map_err(|_| invalid("invalid password"))?;
        }
        let after = options.get("after").cloned();
        let count = options
            .get("count")
            .map_or(Ok(100), |v| v.parse())
            .map_err(|_| invalid("invalid count"))?;
        page(after.as_deref(), count)?;
        let client =
            Client::open(url.as_str()).map_err(|_| invalid("invalid Redis connection settings"))?;
        Ok(Self {
            client,
            scope: scope.to_owned(),
            view,
            after,
            count,
        })
    }
    fn conn(&self) -> FsResult<Connection> {
        self.client.get_connection().map_err(error)
    }
    fn keys_only(&self) -> FsResult<()> {
        if self.view == View::Streams {
            Err(FsError::NotSupported(
                "stream file operations are read-only".into(),
            ))
        } else {
            Ok(())
        }
    }
    pub fn put(&self, key: &str, bytes: &[u8], exclusive: bool) -> FsResult<()> {
        self.keys_only()?;
        if key.is_empty() {
            return Err(invalid("empty key"));
        }
        let mut conn = self.conn()?;
        if exclusive {
            let result: Option<String> = redis::cmd("SET")
                .arg(key)
                .arg(bytes)
                .arg("NX")
                .query(&mut conn)
                .map_err(error)?;
            if result.is_none() {
                return Err(FsError::AlreadyExists(key.to_owned()));
            }
        } else {
            redis::cmd("EVAL")
                .arg(WRITE_STRING)
                .arg(1)
                .arg(key)
                .arg(bytes)
                .query::<()>(&mut conn)
                .map_err(error)?;
        }
        Ok(())
    }
    pub fn entries(&self, key: &str, after: Option<&str>, count: usize) -> FsResult<Vec<Entry>> {
        page(after, count)?;
        let start = after.map_or_else(|| "-".to_owned(), |id| format!("({id}"));
        let rows: Option<Vec<Entry>> = redis::cmd("EVAL_RO")
            .arg(STREAM_PAGE)
            .arg(1)
            .arg(key)
            .arg(start)
            .arg(count)
            .query(&mut self.conn()?)
            .map_err(error)?;
        rows.ok_or_else(|| FsError::NotFound(key.into()))
    }
    pub fn bytes(&self, key: &str) -> FsResult<Vec<u8>> {
        if self.view == View::Keys {
            let value: Option<Vec<u8>> = redis::cmd("GET")
                .arg(key)
                .query(&mut self.conn()?)
                .map_err(error)?;
            return value.ok_or_else(|| FsError::NotFound(key.into()));
        }
        let mut out = Vec::new();
        for (id, fields) in self.entries(key, self.after.as_deref(), self.count)? {
            let fields: Vec<_> = fields
                .into_iter()
                .map(|(k, v)| [STANDARD.encode(k), STANDARD.encode(v)])
                .collect();
            serde_json::to_writer(&mut out, &serde_json::json!({"id":id,"fields":fields}))
                .map_err(std::io::Error::other)?;
            out.push(b'\n');
        }
        Ok(out)
    }
    fn children(&self, path: &str, detail: bool) -> FsResult<Vec<FileInfo>> {
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        let mut pattern = String::new();
        for c in prefix.chars() {
            if matches!(c, '*' | '?' | '[' | ']' | '\\') {
                pattern.push('\\')
            }
            pattern.push(c)
        }
        pattern.push('*');
        let mut entries = BTreeMap::new();
        let mut cursor = 0u64;
        let mut conn = self.conn()?;
        loop {
            let (next, keys): (u64, Vec<Vec<u8>>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("TYPE")
                .arg(self.view.redis_type())
                .query(&mut conn)
                .map_err(error)?;
            for key in keys {
                let Ok(key) = String::from_utf8(key) else {
                    continue;
                };
                let Some(rest) = key.strip_prefix(&prefix) else {
                    continue;
                };
                if rest.is_empty() || rest.starts_with('/') {
                    continue;
                }
                if let Some((child, _)) = rest.split_once('/') {
                    let name = format!("{prefix}{child}");
                    entries
                        .entry(name.clone())
                        .or_insert_with(|| FileInfo::directory(name));
                } else if !detail {
                    entries.insert(key.clone(), FileInfo::file(key, 0));
                } else if let Some(info) = self.exact(&mut conn, &key)? {
                    entries.insert(key, info);
                }
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        Ok(entries.into_values().collect())
    }
    fn exact(&self, conn: &mut Connection, key: &str) -> FsResult<Option<FileInfo>> {
        if self.view == View::Keys {
            let size: Option<u64> = redis::cmd("EVAL_RO")
                .arg(STRING_SIZE)
                .arg(1)
                .arg(key)
                .query(conn)
                .map_err(error)?;
            return Ok(size.map(|n| FileInfo::file(key, n)));
        }
        let kind: String = redis::cmd("TYPE").arg(key).query(conn).map_err(error)?;
        if kind != "stream" {
            return Ok(None);
        }
        Ok(Some(FileInfo::file(key, self.bytes(key)?.len() as u64)))
    }
}

fn page(after: Option<&str>, count: usize) -> FsResult<()> {
    if !(1..=1000).contains(&count) {
        return Err(invalid("count must be between 1 and 1000"));
    }
    if let Some(id) = after {
        entry_id(id, "after")?;
    }
    Ok(())
}

fn entry_id(id: &str, name: &str) -> FsResult<()> {
    if !id.split_once('-').is_some_and(|(ms, seq)| {
        [ms, seq].iter().all(|s| {
            !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) && s.parse::<u64>().is_ok()
        })
    }) {
        return Err(invalid(&format!("{name} must be a Redis ms-sequence ID")));
    }
    Ok(())
}

impl FileSystem for RedisFs {
    fn protocol(&self) -> &[&str] {
        match self.view {
            View::Keys => &["redis+kv"],
            View::Streams => &["redis+stream"],
        }
    }
    fn strip_protocol(&self, path: &str) -> String {
        let path = path
            .strip_prefix(self.view.protocol())
            .and_then(|p| p.strip_prefix("://"))
            .unwrap_or(path);
        path.strip_prefix(&self.scope)
            .filter(|s| s.is_empty() || s.starts_with('/'))
            .map_or(path, |s| s.strip_prefix('/').unwrap_or(s))
            .to_owned()
    }
    fn unstrip_protocol(&self, path: &str) -> String {
        format!("{}://{}/{}", self.view.protocol(), self.scope, path)
    }
    fn io_capabilities(&self) -> fsspec_rs::IoCapabilities {
        fsspec_rs::IoCapabilities {
            write_missing: self.view == View::Keys,
            ..Default::default()
        }
    }
    fn write(
        &self,
        path: &str,
        data: &[u8],
        options: fsspec_rs::WriteOptions,
    ) -> Result<fsspec_rs::WriteResult, fsspec_rs::OperationError> {
        use fsspec_rs::{Condition, ErrorKind, OperationError, WriteResult};
        if options.condition != Some(Condition::Missing) {
            return fsspec_rs::write_default(self, path, data, options);
        }
        match self.put(path, data, true) {
            Ok(()) => Ok(WriteResult { validator: None }),
            Err(FsError::AlreadyExists(_)) => Err(OperationError::Conflict(path.into())),
            Err(FsError::IoError(e)) => Err(OperationError::Detailed {
                kind: ErrorKind::UnknownOutcome,
                message: format!("could not confirm create of {path}: {e}"),
                retry_safe: false,
            }),
            Err(e) => Err(e.into()),
        }
    }
    fn pipe_file(&self, path: &str, data: &[u8]) -> FsResult<()> {
        self.put(path, data, false)
    }
    fn ls(&self, path: &str, detail: bool) -> FsResult<Vec<FileInfo>> {
        if !path.is_empty() {
            if let Some(info) = self.exact(&mut self.conn()?, path)? {
                return Ok(vec![info]);
            }
        }
        let entries = self.children(path, detail)?;
        if entries.is_empty() && !path.is_empty() {
            return Err(FsError::NotFound(path.into()));
        }
        Ok(entries)
    }
    fn info(&self, path: &str) -> FsResult<FileInfo> {
        if path.is_empty() {
            return Ok(FileInfo::directory(path));
        }
        if let Some(info) = self.exact(&mut self.conn()?, path)? {
            return Ok(info);
        }
        if self.children(path, false)?.is_empty() {
            return Err(FsError::NotFound(path.into()));
        }
        Ok(FileInfo::directory(path))
    }
    fn rm_file(&self, path: &str) -> FsResult<()> {
        self.keys_only()?;
        let n: i64 = redis::cmd("EVAL")
            .arg(DELETE_STRING)
            .arg(1)
            .arg(path)
            .query(&mut self.conn()?)
            .map_err(error)?;
        if n == 0 {
            Err(FsError::NotFound(path.into()))
        } else {
            Ok(())
        }
    }
    fn cp_file(&self, src: &str, dst: &str) -> FsResult<()> {
        self.keys_only()?;
        self.put(dst, &self.bytes(src)?, false)
    }
    fn mkdir(&self, _: &str, _: bool) -> FsResult<()> {
        self.keys_only()
    }
    fn rmdir(&self, _: &str) -> FsResult<()> {
        Err(FsError::NotSupported(
            "directories are implicit prefixes".into(),
        ))
    }
    fn open(
        &self,
        path: &str,
        mode: OpenMode,
        _: Option<OpenOptions>,
    ) -> FsResult<Box<dyn FsFile>> {
        file::open(self, path, mode)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn storage_options_schema_describes_stream_options_only_for_streams() {
        let keys: serde_json::Value =
            serde_json::from_str(RedisFactory(View::Keys).storage_options_schema()).unwrap();
        let streams: serde_json::Value =
            serde_json::from_str(RedisFactory(View::Streams).storage_options_schema()).unwrap();
        assert!(keys["properties"].get("count").is_none());
        assert_eq!(streams["properties"]["count"]["type"], "string");
        assert_eq!(streams["properties"]["password"]["writeOnly"], true);
        assert!(keys["properties"].get("endpoint").is_none());
    }

    use super::*;
    #[test]
    fn registry_scopes_separate_databases_and_hosts() {
        assert_eq!(scope("[::1]:6380/2/logs/events"), "[::1]:6380/2");
        assert_ne!(scope("localhost/0/key"), scope("localhost/1/key"));
    }
    #[test]
    fn invalid_pages_fail_before_connecting() {
        for id in ["0", "-", "1-2-3", "1-*", "+1-1"] {
            assert!(page(Some(id), 1).is_err())
        }
        assert!(page(Some("123-0"), 1000).is_ok());
        assert!(page(None, 1001).is_err());
    }
}
