use super::*;
use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};

struct RedisFile {
    fs: RedisFs,
    key: String,
    mode: OpenMode,
    data: Cursor<Vec<u8>>,
    closed: bool,
}

pub(super) fn open(fs: &RedisFs, key: &str, mode: OpenMode) -> FsResult<Box<dyn FsFile>> {
    let data = match mode {
        OpenMode::Read => fs.bytes(key)?,
        OpenMode::Write | OpenMode::Exclusive => {
            fs.keys_only()?;
            Vec::new()
        }
        OpenMode::Append => return Err(FsError::NotSupported("append is unsupported".into())),
    };
    Ok(Box::new(RedisFile {
        fs: fs.clone(),
        key: key.into(),
        mode,
        data: Cursor::new(data),
        closed: false,
    }))
}

impl Read for RedisFile {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        if self.closed || self.mode != OpenMode::Read {
            return Err(io::Error::other("file is not readable"));
        }
        self.data.read(b)
    }
}
impl Write for RedisFile {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        if self.closed || self.mode == OpenMode::Read {
            return Err(io::Error::other("file is not writable"));
        }
        self.data.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Seek for RedisFile {
    fn seek(&mut self, p: SeekFrom) -> io::Result<u64> {
        self.data.seek(p)
    }
}
impl FsFile for RedisFile {
    fn info(&self) -> FsResult<FileInfo> {
        Ok(FileInfo::file(&self.key, self.data.get_ref().len() as u64))
    }
    fn size(&self) -> FsResult<Option<u64>> {
        Ok(Some(self.data.get_ref().len() as u64))
    }
    fn commit(&mut self) -> FsResult<()> {
        if !self.closed && self.mode != OpenMode::Read {
            self.fs.put(
                &self.key,
                self.data.get_ref(),
                self.mode == OpenMode::Exclusive,
            )?;
        }
        self.closed = true;
        Ok(())
    }
    fn discard(&mut self) -> FsResult<()> {
        self.closed = true;
        Ok(())
    }
}
