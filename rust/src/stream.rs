use std::time::Duration;

use fsspec_rs::{FsError, FsResult};

use crate::{entry_id, error, invalid, page, Entry, RedisFs, View};

/// Next pending-entry cursor, claimed entries, and IDs removed because their entries were deleted.
pub type ClaimPage = (String, Vec<Entry>, Vec<String>);

/// A worker reading one stream in one consumer group.
pub struct RedisConsumer {
    fs: RedisFs,
    key: String,
    group: String,
    name: String,
}

impl RedisFs {
    fn stream_key(&self, key: &str) -> FsResult<()> {
        if self.view != View::Streams {
            return Err(FsError::NotSupported("requires redis+stream".into()));
        }
        if key.is_empty() {
            return Err(invalid("empty stream key"));
        }
        Ok(())
    }

    /// Append one entry using a server-generated ID. Duplicate field names retain their order.
    pub fn append_entry<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        key: &str,
        fields: &[(K, V)],
    ) -> FsResult<String> {
        self.stream_key(key)?;
        if fields.is_empty() {
            return Err(invalid("a stream entry requires at least one field"));
        }
        let mut cmd = redis::cmd("XADD");
        cmd.arg(key).arg("*");
        for (field, value) in fields {
            cmd.arg(field.as_ref()).arg(value.as_ref());
        }
        cmd.query(&mut self.conn()?).map_err(error)
    }

    /// Create the group and, if needed, its stream. An existing group keeps its position.
    pub fn create_group(&self, key: &str, group: &str, start: &str) -> FsResult<bool> {
        self.stream_key(key)?;
        if group.is_empty() {
            return Err(invalid("empty consumer group"));
        }
        if start != "$" {
            entry_id(start, "start")?;
        }
        match redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(key)
            .arg(group)
            .arg(start)
            .arg("MKSTREAM")
            .query::<()>(&mut self.conn()?)
        {
            Ok(()) => Ok(true),
            Err(e) if e.code() == Some("BUSYGROUP") => Ok(false),
            Err(e) => Err(error(e)),
        }
    }

    /// Bind a local handle to a group. The first read or claim registers the worker with Redis.
    pub fn consumer(&self, key: &str, group: &str, name: &str) -> FsResult<RedisConsumer> {
        self.stream_key(key)?;
        if group.is_empty() || name.is_empty() {
            return Err(invalid("consumer group and name must be nonempty"));
        }
        Ok(RedisConsumer {
            fs: self.clone(),
            key: key.into(),
            group: group.into(),
            name: name.into(),
        })
    }
}

impl RedisConsumer {
    /// Deliver a page of new entries, returning immediately when none are available.
    pub fn read(&self, count: usize) -> FsResult<Vec<Entry>> {
        page(None, count)?;
        let result: Vec<(String, Vec<Entry>)> = redis::cmd("XREADGROUP")
            .arg("GROUP")
            .arg(&self.group)
            .arg(&self.name)
            .arg("COUNT")
            .arg(count)
            .arg("STREAMS")
            .arg(&self.key)
            .arg(">")
            .query(&mut self.fs.conn()?)
            .map_err(error)?;
        Ok(result
            .into_iter()
            .next()
            .map_or_else(Vec::new, |(_, entries)| entries))
    }

    /// Claim idle pending entries starting at the given cursor. A returned cursor of 0-0 ends this pass.
    pub fn reclaim(&self, min_idle: Duration, start: &str, count: usize) -> FsResult<ClaimPage> {
        page(None, count)?;
        entry_id(start, "start")?;
        let millis = i64::try_from(min_idle.as_nanos().div_ceil(1_000_000))
            .map_err(|_| invalid("min_idle exceeds the Redis millisecond range"))?;
        redis::cmd("XAUTOCLAIM")
            .arg(&self.key)
            .arg(&self.group)
            .arg(&self.name)
            .arg(millis)
            .arg(start)
            .arg("COUNT")
            .arg(count)
            .query(&mut self.fs.conn()?)
            .map_err(error)
    }

    /// Acknowledge one ID for the group. Returns false if it was no longer pending.
    pub fn ack(&self, id: &str) -> FsResult<bool> {
        entry_id(id, "id")?;
        redis::cmd("XACK")
            .arg(&self.key)
            .arg(&self.group)
            .arg(id)
            .query(&mut self.fs.conn()?)
            .map_err(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_commands_validate_before_connecting() {
        let fs = RedisFs::new(View::Keys, "localhost/0", &Default::default()).unwrap();
        assert!(matches!(
            fs.append_entry("x", &[(b"k", b"v")]),
            Err(FsError::NotSupported(_))
        ));
        assert!(fs.create_group("x", "group", "0-0").is_err());
        assert!(fs.consumer("x", "group", "worker").is_err());

        let fs = RedisFs::new(View::Streams, "localhost/0", &Default::default()).unwrap();
        assert!(fs.consumer("", "group", "worker").is_err());
        let worker = fs.consumer("x", "group", "worker").unwrap();
        assert!(matches!(
            worker.reclaim(Duration::ZERO, "$", 1),
            Err(FsError::InvalidArgument(_))
        ));
        assert!(matches!(worker.ack("*"), Err(FsError::InvalidArgument(_))));
    }
}
