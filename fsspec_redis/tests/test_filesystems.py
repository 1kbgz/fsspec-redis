import json
import shutil
import socket
import subprocess
import time

import fsspec
import pytest
import redis


@pytest.fixture(scope="module")
def endpoint(tmp_path_factory):
    executable = shutil.which("redis-server")
    if executable is None:
        pytest.skip("requires redis-server")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with subprocess.Popen(
        [executable, "--bind", "127.0.0.1", "--port", str(port), "--dir", str(tmp_path_factory.mktemp("redis")), "--save", "", "--appendonly", "no"],
        stdout=subprocess.DEVNULL,
    ) as server:
        try:
            client = redis.Redis(host="127.0.0.1", port=port)
            for _ in range(100):
                if server.poll() is not None:
                    pytest.fail("Redis exited during startup")
                try:
                    if client.ping():
                        break
                except redis.ConnectionError:
                    time.sleep(0.05)
            else:
                pytest.fail("Redis did not start")
            yield f"127.0.0.1:{port}/2"
        finally:
            server.terminate()


@pytest.mark.parametrize("url", ["redis+kv://host/key", "redis+stream://user:pass@host/0/key", "redis+kv://host/-1/key"])
def test_invalid_url(url):
    with pytest.raises(ValueError):
        fsspec.core.url_to_fs(url)


def test_page_options():
    with pytest.raises(ValueError, match="count"):
        fsspec.filesystem("redis+stream", count=0)
    with pytest.raises(ValueError, match="after"):
        fsspec.filesystem("redis+stream", after="bad")


def test_objects(endpoint):
    url = f"redis+kv://{endpoint}/folder/file"
    with fsspec.open(url, "wb") as writer:
        writer.write(b"hello\xff")
    with fsspec.open(url, "rb") as reader:
        assert reader.read() == b"hello\xff"
    fs, key = fsspec.core.url_to_fs(url)
    assert fs.unstrip_protocol(key) == url
    assert fs.info(key)["size"] == 6
    assert fs.cat_file(key, -2) == b"o\xff"
    assert fs.ls("folder", detail=False) == [key]
    assert fs.info("folder")["type"] == "directory"
    fs.pipe_file("gl*b/data", b"")
    fs.pipe_file("glXb/other", b"")
    assert fs.ls("gl*b", detail=False) == ["gl*b/data"]
    with pytest.raises(FileExistsError), fs.open(key, "xb") as writer:
        writer.write(b"replacement")
    fs.cp_file(key, "copy")
    fs.rm_file(key)
    with pytest.raises(FileNotFoundError):
        fs.cat_file(key)
    with pytest.raises(FileNotFoundError):
        fs.rm_file(key)
    assert fs.cat_file("copy") == b"hello\xff"
    other = fsspec.filesystem("redis+kv", endpoint=endpoint.replace("/2", "/1"))
    assert not other.exists("copy")


def test_abort_and_commit(endpoint):
    fs = fsspec.filesystem("redis+kv", endpoint=endpoint)
    with pytest.raises(RuntimeError), fs.open("aborted", "wb") as writer:
        writer.write(b"discard")
        raise RuntimeError
    assert not fs.exists("aborted")
    with fs.transaction:
        with fs.open("committed", "wb") as writer:
            writer.write(b"ok")
        assert not fs.exists("committed")
    assert fs.cat_file("committed") == b"ok"


def test_stream_pages_preserve_fields_and_consumer_state(endpoint):
    client = redis.Redis.from_url(f"redis://{endpoint}")
    client.execute_command("XADD", "orders", "1-0", b"x", b"\xff", b"x", b"")
    client.xadd("orders", {"k": "v"}, id="2-0")
    client.xgroup_create("orders", "workers", id="0-0")
    url = f"redis+stream://{endpoint}/orders"
    fs, key = fsspec.core.url_to_fs(url)
    assert fs.read_entries(key, count=1) == [("1-0", [(b"x", b"\xff"), (b"x", b"")])]
    assert fs.read_entries(key, after="1-0") == [("2-0", [(b"k", b"v")])]
    assert fs.read_entries(key, after="2-0") == []
    with fsspec.open(url, "rb", count=1) as page:
        assert json.loads(page.read()) == {"id": "1-0", "fields": [["eA==", "/w=="], ["eA==", ""]]}
    assert fs.info(key)["size"] == len(fs.cat_file(key))
    assert fs.ls("", detail=False) == ["orders"]
    assert client.xinfo_groups(key)[0]["last-delivered-id"] == b"0-0"
    assert client.xpending(key, "workers")["pending"] == 0
    with pytest.raises(FileNotFoundError):
        fs.read_entries("missing")
    with pytest.raises(NotImplementedError):
        fs.open(key, "wb")
    kv = fsspec.filesystem("redis+kv", endpoint=endpoint)
    with pytest.raises(ValueError):
        kv.pipe_file(key, b"replacement")
    with pytest.raises(FileNotFoundError):
        kv.rm_file(key)
    assert client.xlen(key) == 2


def test_exclusive_writers_and_ttl(endpoint):
    from concurrent.futures import ThreadPoolExecutor

    fs = fsspec.filesystem("redis+kv", endpoint=endpoint)

    def create(value):
        try:
            fs.pipe_file("exclusive", value, mode="create")
        except FileExistsError:
            return None
        return value

    with ThreadPoolExecutor(max_workers=4) as pool:
        winners = [v for v in pool.map(create, [b"a", b"b", b"c", b"d"]) if v]
    assert winners == [fs.cat_file("exclusive")]
    client = redis.Redis.from_url(f"redis://{endpoint}")
    client.expire("exclusive", 300)
    fs.pipe_file("exclusive", b"new")
    assert client.ttl("exclusive") == -1


def test_read_through_native_registry(endpoint):
    import ctypes as ct
    import sys
    from pathlib import Path

    import fsspec_rs
    from fsspec_rs.fsspec_rs import protocols

    fs = fsspec.filesystem("redis+kv", endpoint=endpoint)
    fs.pipe_file("native/key", b"native\x00bytes")
    assert {"redis+kv", "redis+stream"} <= set(protocols())

    class Buffer(ct.Structure):
        _fields_ = [("data", ct.c_void_p), ("length", ct.c_size_t)]

    library = {"win32": "fsspec.dll", "darwin": "libfsspec.dylib"}.get(sys.platform, "libfsspec.so")
    lib = ct.CDLL(str(Path(fsspec_rs.get_library_dirs()[0]) / library))
    lib.fsspec_url_to_fs.argtypes = [ct.c_char_p, ct.c_size_t, ct.c_void_p, ct.POINTER(ct.c_void_p), ct.POINTER(Buffer)]
    lib.fsspec_fs_cat_file.argtypes = [ct.c_void_p, ct.c_char_p, ct.c_size_t, ct.c_void_p, ct.c_void_p, ct.POINTER(Buffer)]
    lib.fsspec_string_free.argtypes = [Buffer]
    lib.fsspec_bytes_free.argtypes = [Buffer]
    lib.fsspec_fs_release.argtypes = [ct.c_void_p]

    class Condition(ct.Structure):
        _fields_ = [("kind", ct.c_uint32), ("validator", ct.c_void_p)]

    class WriteOptions(ct.Structure):
        _fields_ = [("size", ct.c_size_t), ("condition", ct.POINTER(Condition))]

    class WriteResult(ct.Structure):
        _fields_ = [("scope", Buffer), ("value", Buffer)]

    lib.fsspec_fs_write.argtypes = [
        ct.c_void_p,
        ct.c_char_p,
        ct.c_size_t,
        ct.c_char_p,
        ct.c_size_t,
        ct.POINTER(WriteOptions),
        ct.POINTER(WriteResult),
    ]
    lib.fsspec_write_result_free.argtypes = [WriteResult]
    url = f"redis+kv://{endpoint}/native/key".encode()
    handle, path, result = ct.c_void_p(), Buffer(), Buffer()
    assert lib.fsspec_url_to_fs(url, len(url), None, ct.byref(handle), ct.byref(path)) == 0
    try:
        key = ct.string_at(path.data, path.length)
        assert key == b"native/key"
        assert lib.fsspec_fs_cat_file(handle, key, len(key), None, None, ct.byref(result)) == 0
        assert ct.string_at(result.data, result.length) == b"native\x00bytes"
        # FSSPEC_CONDITION_MISSING and FSSPEC_CONFLICT from fsspec.h.
        options = WriteOptions(ct.sizeof(WriteOptions), ct.pointer(Condition(2, None)))
        written = WriteResult()
        assert lib.fsspec_fs_write(handle, b"unique", 6, b"value", 5, ct.byref(options), ct.byref(written)) == 0
        lib.fsspec_write_result_free(written)
        assert lib.fsspec_fs_write(handle, b"unique", 6, b"other", 5, ct.byref(options), ct.byref(written)) == 10
        assert fs.cat_file("unique") == b"value"
    finally:
        lib.fsspec_bytes_free(result)
        lib.fsspec_string_free(path)
        lib.fsspec_fs_release(handle)
