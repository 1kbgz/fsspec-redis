# fsspec-redis

Redis keys and streams through fsspec

[![Build Status](https://github.com/1kbgz/fsspec-redis/actions/workflows/build.yaml/badge.svg?branch=main&event=push)](https://github.com/1kbgz/fsspec-redis/actions/workflows/build.yaml)
[![License](https://img.shields.io/github/license/1kbgz/fsspec-redis)](https://github.com/1kbgz/fsspec-redis)

## Read and write Redis keys

Use `redis+kv://host:port/db/key` for a Redis string. The database number is required. This example uses a standalone Redis 7 or newer on localhost.

```python
import fsspec

url = "redis+kv://localhost:6379/0/reports/orders.csv"
with fsspec.open(url, "wb") as out:
    out.write(b"order_id,total\n1,12\n")

fs, key = fsspec.core.url_to_fs(url)
assert fs.ls("reports", detail=False) == [key]  # in an otherwise empty database
print(fs.cat_file(key).decode())
```

Use `fs.pipe_file(key, data, mode="create")` for atomic create-if-absent. An existing key raises `FileExistsError`. A normal write replaces a string and clears its TTL. The backend refuses to replace or delete other Redis types. Readers and writers buffer one object in memory. When using `fs.open(..., "wb")` directly, a clean context exit publishes the buffer and an exception discards it.

Keys are UTF-8 paths. Slashes form directory prefixes. An exact key takes precedence when a prefix has the same name. Listings use Redis `SCAN` and can change during traversal. Redis controls expiration, eviction and persistence.

## Read a page from a stream

Open the stream with `redis+stream`. Each entry contains its Redis ID and an ordered list of binary field/value pairs, including repeated fields.

```python
import fsspec

fs, key = fsspec.core.url_to_fs("redis+stream://localhost:6379/0/orders")
fs.append_entry(key, [(b"status", b"paid")])
fs.append_entry(key, [(b"status", b"shipped")])
entries = fs.read_entries(key, count=1)
if entries:
    entry_id, fields = entries[0]
    print(entry_id, fields)
    print(fs.read_entries(key, after=entry_id, count=1))
```

`after` is exclusive. Reads return up to 100 entries by default and accept a `count` from 1 through 1000. For a file-like page, use `fsspec.open(url, "rb", after=entry_id, count=100)`. Each JSON line has an `id` and a `fields` array of base64-encoded pairs. Reads use `XRANGE` and leave consumer-group delivery and acknowledgements untouched. Trimming or expiration can remove entries between reads.

Both protocols accept `username`, `password`, and `tls=True` as storage options. Pass credentials separately from the URL. The Redis ACL must allow the requested commands, including `EVAL_RO` for metadata and stream reads and `EVAL` for type-checked mutations.

## Process entries with a consumer group

Create a group once and give each running worker a distinct name. By default the group reads from the beginning. Pass `start="$"` to receive future entries, or a full Redis ID to begin after that entry. Repeating `create_group` returns `False` and preserves the group's position.

```python
fs.create_group(key, "billing")
worker = fs.consumer(key, "billing", "worker-a")
for entry_id, fields in worker.read(count=100):
    process_order(entry_id, fields)  # application code
    worker.ack(entry_id)
```

`read` returns immediately with up to 1000 new entries. After a crash, another worker can claim deliveries that have been idle for at least `min_idle` seconds. Choose an interval longer than normal processing time. Continue from the returned cursor until it reaches `"0-0"`, including when a page contains no entries.

```python
worker = fs.consumer(key, "billing", "worker-b")
cursor = "0-0"
while True:
    cursor, entries, deleted = worker.reclaim(min_idle=60, start=cursor, count=100)
    for entry_id in deleted:
        record_missing_order(entry_id)  # trimmed or deleted before recovery
    for entry_id, fields in entries:
        process_order(entry_id, fields)
        worker.ack(entry_id)
    if cursor == "0-0":
        break
```

Delivery is at least once while Redis retains the entries and group state. A worker can finish processing and crash before acknowledging. Use the stream key and entry ID to deduplicate repeated work. Acknowledgment applies to the group and leaves the entry available to other groups and ordinary scans. Redis assigns a fresh ID to each append, so retrying an append after a lost response can produce a second entry.

The Redis ACL must allow `XADD` for producers, `XGROUP CREATE` for group setup and `XREADGROUP`, `XAUTOCLAIM` and `XACK` for workers.

## Rust

The `fsspec_redis` crate exports `RedisFs` and `RedisFactory`. Register a factory for each protocol with `fsspec_rs::try_register_filesystem`. Importing `fsspec_redis` in Python registers both factories in the shared native registry.

> [!NOTE]
> This library was generated using [copier](https://copier.readthedocs.io/en/stable/) from the [Base Python Project Template repository](https://github.com/python-project-templates/base).
