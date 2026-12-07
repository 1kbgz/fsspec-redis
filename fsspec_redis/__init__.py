__version__ = "0.1.0"

import fsspec_rs  # Load the shared registry before the Redis extension.

from .filesystem import RedisFileSystem, RedisStreamFileSystem
from .fsspec_redis import RedisConsumer

__all__ = ["RedisConsumer", "RedisFileSystem", "RedisStreamFileSystem"]
