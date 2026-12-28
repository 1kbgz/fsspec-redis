import io
from collections.abc import Sequence

from fsspec.spec import AbstractFileSystem

from ._storage_options import RedisFileSystemOptions, RedisStreamFileSystemOptions
from .fsspec_redis import RedisConsumer, RustRedis


def _metadata(row):
    name, size, directory = row
    return {"name": name, "size": size, "type": "directory" if directory else "file"}


class _Writer(io.BytesIO):
    def __init__(self, backend, key, exclusive, autocommit):
        super().__init__()
        self.backend = backend
        self.key = key
        self.exclusive = exclusive
        self.autocommit = autocommit
        self.pending = None

    def close(self):
        if not self.closed:
            self.pending = self.getvalue()
            super().close()
            if self.autocommit:
                self.commit()

    def commit(self):
        if self.pending is not None:
            self.backend.put(self.key, self.pending, self.exclusive)
            self.pending = None

    def discard(self):
        self.pending = None
        super().close()

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is None:
            self.close()
        else:
            self.discard()

    def __del__(self):
        super().close()


class RedisFileSystem(AbstractFileSystem):
    """Read and write Redis strings as byte objects. Slashes group keys into prefixes."""

    protocol = "redis+kv"
    storage_options_type = RedisFileSystemOptions
    root_marker = ""

    def __init__(self, endpoint="localhost:6379/0", *, username=None, password=None, tls=False, **kwargs):
        stream = self.protocol == "redis+stream"
        page_options = {key: kwargs[key] for key in ("after", "count") if key in kwargs} if stream else {}
        self.storage_options_type(endpoint=endpoint, username=username, password=password, tls=tls, **page_options)
        options = self._client_options(kwargs)
        unknown = kwargs.keys() - {"use_listings_cache", "listings_expiry_time", "max_paths"}
        if unknown:
            raise TypeError(f"unknown Redis storage options: {', '.join(sorted(unknown))}")
        super().__init__(**kwargs)
        options["tls"] = "true" if tls else "false"
        if username is not None:
            options["username"] = username
        if password is not None:
            options["password"] = password
        self.endpoint = endpoint
        self.backend = RustRedis(stream, endpoint, options)

    def _client_options(self, kwargs):
        return {}

    @classmethod
    def _get_kwargs_from_urls(cls, path):
        if "://" not in path:
            return {}
        address = path.split("://", 1)[1].split("/", 2)
        if len(address) < 2:
            raise ValueError("expected host[:port]/database")
        return {"endpoint": "/".join(address[:2])}

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, (tuple, list)):
            return [cls._strip_protocol(p) for p in path]
        path = str(path)
        if path.startswith(f"{cls.protocol}://"):
            parts = path.split("://", 1)[1].split("/", 2)
            return parts[2] if len(parts) == 3 else ""
        return path

    def _key(self, path):
        if "://" in path and path.startswith(f"{self.protocol}://") and self._get_kwargs_from_urls(path)["endpoint"] != self.endpoint:
            raise ValueError("URL belongs to a different Redis endpoint")
        return self._strip_protocol(path)

    def unstrip_protocol(self, name):
        return f"{self.protocol}://{self.endpoint}/{self._key(name)}"

    def ls(self, path, detail=True, **kwargs):
        rows = self.backend.ls(self._key(path).rstrip("/"), detail)
        return [_metadata(r) for r in rows] if detail else [r[0] for r in rows]

    def info(self, path, **kwargs):
        return _metadata(self.backend.info(self._key(path).rstrip("/")))

    def cat_file(self, path, start=None, end=None, **kwargs):
        return self.backend.get(self._key(path))[start:end]

    def pipe_file(self, path, value, mode="overwrite", **kwargs):
        if mode not in {"overwrite", "create"}:
            raise ValueError("expected overwrite or create")
        self.backend.put(self._key(path), bytes(value), mode == "create")

    def rm_file(self, path):
        self.backend.remove(self._key(path))

    def cp_file(self, path1, path2, **kwargs):
        self.pipe_file(path2, self.cat_file(path1))

    def mkdir(self, path, create_parents=True, **kwargs):
        pass

    def open(self, path, mode="rb", block_size=None, cache_options=None, compression=None, **kwargs):
        return super().open(self._key(path), mode, block_size, cache_options, compression, **kwargs)

    def _open(self, path, mode="rb", block_size=None, autocommit=True, cache_options=None, **kwargs):
        if mode == "rb":
            return io.BytesIO(self.cat_file(path))
        if mode in {"wb", "xb"} and self.protocol == "redis+kv":
            return _Writer(self.backend, self._key(path), mode == "xb", autocommit)
        raise NotImplementedError(f"{mode} is unsupported for {self.protocol}")


class RedisStreamFileSystem(RedisFileSystem):
    """Append stream entries, read pages by ID, and open consumer-group workers."""

    protocol = "redis+stream"
    storage_options_type = RedisStreamFileSystemOptions

    def _client_options(self, kwargs):
        return {k: str(kwargs.pop(k)) for k in ("after", "count") if k in kwargs}

    def read_entries(self, path, *, after=None, count=100):
        """Return (ID, ordered field/value pairs). Field names and values are bytes."""
        return self.backend.entries(self._key(path), after, count)

    def append_entry(self, path: str, fields: Sequence[tuple[bytes, bytes]]) -> str:
        """Append ordered binary field/value pairs and return the assigned Redis ID."""
        return self.backend.append_entry(self._key(path), fields)

    def create_group(self, path: str, group: str, *, start: str = "0-0") -> bool:
        """Create the stream and group if needed. Return False for an existing group."""
        return self.backend.create_group(self._key(path), group, start)

    def consumer(self, path: str, group: str, name: str) -> RedisConsumer:
        """Open a worker handle for an existing group."""
        return self.backend.consumer(self._key(path), group, name)
