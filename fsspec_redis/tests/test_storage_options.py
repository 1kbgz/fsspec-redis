from dataclasses import fields

import fsspec
import pytest


def test_only_redis_stream_advertises_pagination_and_keeps_url_options():
    keys = fsspec.get_filesystem_class("redis+kv").storage_options_type
    streams = fsspec.get_filesystem_class("redis+stream").storage_options_type
    assert {f.name for f in fields(keys)} == {"endpoint", "username", "password", "tls"}
    assert {f.name for f in fields(streams)} == {"endpoint", "username", "password", "tls", "after", "count"}
    fs, path = fsspec.core.url_to_fs("redis+stream://localhost:6379/2/entries", count="7", after="1-0")
    assert path == "entries"
    assert fs.storage_options == {"endpoint": "localhost:6379/2", "count": "7", "after": "1-0"}


def test_redis_option_diagnostics_hide_credentials():
    cls = fsspec.get_filesystem_class("redis+kv")
    assert "secret" not in repr(cls.storage_options_type(password="secret"))
    with pytest.raises((TypeError, ValueError)) as exc:
        cls.storage_options_type(password=["secret"])
    assert "secret" not in str(exc.value)
    error_json = getattr(exc.value, "json", None)
    if callable(error_json):
        assert "secret" not in error_json()
