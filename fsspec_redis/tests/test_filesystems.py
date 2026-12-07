import json
import shutil
import socket
import subprocess
import sys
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
    assert "orders" in fs.ls("", detail=False)
    assert "copy" not in fs.ls("", detail=False)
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


def test_reclaim_and_ack_after_worker_exit(endpoint):
    url = f"redis+stream://{endpoint}/jobs"
    fs, key = fsspec.core.url_to_fs(url)
    fields = [(b"\xff", b"\x00"), (b"\xff", b""), (b"", b"value")]
    first = fs.append_entry(key, fields)
    assert fs.create_group(key, "workers")
    assert fs.create_group(key, "later", start="$")
    assert fs.consumer(key, "later", "reader").read() == []

    # Exit after Redis records delivery, before any application cleanup or acknowledgment.
    worker = """
import os, sys, fsspec
fs, key = fsspec.core.url_to_fs(sys.argv[1])
[(entry_id, fields)] = fs.consumer(key, 'workers', 'worker-a').read(count=1)
assert entry_id == sys.argv[2]
os._exit(17)
"""
    result = subprocess.run([sys.executable, "-c", worker, url, first], timeout=30, check=False)
    assert result.returncode == 17

    client = redis.Redis.from_url(f"redis://{endpoint}")
    assert client.xpending_range(key, "workers", "-", "+", 1)[0]["consumer"] == b"worker-a"
    assert fs.read_entries(key) == [(first, fields)]
    assert json.loads(fs.cat_file(key))["id"] == first
    assert client.xpending(key, "workers")["pending"] == 1
    assert not fs.create_group(key, "workers")
    other = fs.consumer(key, "workers", "worker-b")
    assert other.read() == []
    assert other.reclaim(min_idle=3600) == ("0-0", [], [])
    assert other.reclaim(min_idle=0) == ("0-0", [(first, fields)], [])
    assert client.xpending_range(key, "workers", "-", "+", 1)[0]["consumer"] == b"worker-b"
    assert other.ack(first)
    assert not other.ack(first)
    assert client.xpending(key, "workers")["pending"] == 0
    second = fs.append_entry(key, fields)
    assert fs.consumer(key, "later", "reader").read() == [(second, fields)]
    assert other.read() == [(second, fields)]
    assert other.ack(second)
    assert client.xpending(key, "later")["pending"] == 1


def test_reclaim_pages_and_deleted_ids(endpoint):
    fs = fsspec.filesystem("redis+stream", endpoint=endpoint)
    key = "reclaim-pages"
    assert fs.create_group(key, "g")
    fields = [(b"k", b"v")]
    ids = [fs.append_entry(key, fields) for _ in range(4)]
    assert [row[0] for row in fs.consumer(key, "g", "a").read()] == ids
    client = redis.Redis.from_url(f"redis://{endpoint}")
    client.xdel(key, ids[1])
    worker = fs.consumer(key, "g", "b")
    cursor = "0-0"
    recovered, deleted = [], []
    for _ in range(len(ids) + 1):
        cursor, entries, removed = worker.reclaim(start=cursor, min_idle=0, count=1)
        recovered.extend(entry_id for entry_id, _ in entries)
        deleted.extend(removed)
        if cursor == "0-0":
            break
    assert cursor == "0-0"
    assert recovered == [ids[0], *ids[2:]]
    assert deleted == [ids[1]]
    assert [worker.ack(entry_id) for entry_id in recovered] == [True] * 3
    assert client.xpending(key, "g")["pending"] == 0


def test_invalid_group_operations(endpoint):
    fs = fsspec.filesystem("redis+stream", endpoint=endpoint)
    key = "invalid-group"
    worker = fs.consumer(key, "workers", "a")
    with pytest.raises(FileNotFoundError, match="NOGROUP"):
        worker.read()
    with pytest.raises(ValueError, match="start"):
        fs.create_group(key, "workers", start="bad")
    with pytest.raises(ValueError, match="count"):
        worker.read(count=0)
    with pytest.raises(ValueError, match="min_idle"):
        worker.reclaim(min_idle=-1)
    with pytest.raises(ValueError, match="field"):
        fs.append_entry(key, [])
    assert not fs.exists(key)
    kv = fsspec.filesystem("redis+kv", endpoint=endpoint)
    kv.pipe_file(key, b"original")
    with pytest.raises(ValueError):
        fs.append_entry(key, [(b"k", b"v")])
    assert kv.cat_file(key) == b"original"


def test_empty_reclaim_page_can_have_a_continuation(endpoint):
    fs = fsspec.filesystem("redis+stream", endpoint=endpoint)
    key = "idle-entries"
    fs.create_group(key, "g")
    ids = [fs.append_entry(key, [(b"k", b"v")]) for _ in range(12)]
    fs.consumer(key, "g", "a").read()
    client = redis.Redis.from_url(f"redis://{endpoint}")
    client.xclaim(key, "g", "a", min_idle_time=0, message_ids=[ids[-1]], idle=120_000)
    worker = fs.consumer(key, "g", "b")
    cursor, entries, deleted = worker.reclaim(min_idle=60, count=1)
    assert cursor != "0-0"
    assert entries == deleted == []
    _, entries, _ = worker.reclaim(start=cursor, min_idle=60, count=1)
    assert [entry_id for entry_id, _ in entries] == ids[-1:]
