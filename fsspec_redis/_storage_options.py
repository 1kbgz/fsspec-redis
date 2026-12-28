"""Connection and pagination options for Redis filesystems."""

import re
from dataclasses import dataclass, field
from typing import dataclass_transform

try:
    import pydantic
except ModuleNotFoundError as exc:
    if exc.name != "pydantic":
        raise
    pydantic = None

_PYDANTIC_V2 = pydantic is not None and pydantic.VERSION.startswith("2.")


@dataclass_transform(frozen_default=True, kw_only_default=True, field_specifiers=(field,))
def _options(cls):
    if _PYDANTIC_V2:
        from pydantic import ConfigDict, ValidationError, model_validator
        from pydantic.dataclasses import dataclass as validated
        from pydantic_core import InitErrorDetails

        @model_validator(mode="wrap")
        @classmethod
        def redact_errors(cls, data, handler):
            try:
                return handler(data)
            except ValidationError as exc:
                # Pydantic's hide_input_in_errors only applies to str(exc).
                errors = [
                    InitErrorDetails(type=error["type"], loc=error["loc"], ctx=error.get("ctx", {}), input="<redacted>")
                    for error in exc.errors(include_input=False)
                ]
                raise ValidationError.from_exception_data(exc.title, errors, hide_input=True) from None

        cls._redact_errors = redact_errors
        config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)
        return validated(cls, config=config, frozen=True, kw_only=True)
    return dataclass(cls, frozen=True, kw_only=True)


@_options
class RedisFileSystemOptions:
    """Redis connection settings. The URL can supply the endpoint."""

    endpoint: str = "localhost:6379/0"
    username: str | None = None
    password: str | None = field(default=None, repr=False, metadata={"json_schema_extra": {"writeOnly": True}})
    tls: bool = False

    def __post_init__(self):
        if not isinstance(self.endpoint, str):
            raise TypeError("endpoint must be a string")
        for name in ("username", "password"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, str):
                raise TypeError(f"{name} must be a string")
        if not isinstance(self.tls, bool):
            raise TypeError("tls must be a boolean")


@_options
class RedisStreamFileSystemOptions(RedisFileSystemOptions):
    """Redis connection and stream page options."""

    after: str | None = None
    count: int | str = 100

    def __post_init__(self):
        super().__post_init__()
        if self.after is not None and (
            not isinstance(self.after, str)
            or not re.fullmatch(r"[0-9]+-[0-9]+", self.after)
            or any(int(part) >= 2**64 for part in self.after.split("-"))
        ):
            raise ValueError("after must be a Redis ms-sequence ID")
        if (
            not (
                (isinstance(self.count, int) and not isinstance(self.count, bool))
                or (isinstance(self.count, str) and re.fullmatch(r"\+?[0-9]+", self.count))
            )
            or not 1 <= int(self.count) <= 1000
        ):
            raise ValueError("count must be an integer between 1 and 1000")
