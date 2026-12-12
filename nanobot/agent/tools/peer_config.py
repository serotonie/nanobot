from __future__ import annotations

import re
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import Field, field_validator

from nanobot.config_base import Base


class PeerEndpointConfig(Base):
    url: str
    token_file: str
    client_id: str
    chat_id: str

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            parsed.scheme not in {"ws", "wss"} or not parsed.hostname
            or parsed.username or parsed.password or parsed.fragment or parsed.query
        ):
            raise ValueError("peer URL must be a WebSocket URL without credentials or query")
        return value

    @field_validator("token_file")
    @classmethod
    def validate_token_file(cls, value: str) -> str:
        if not Path(value).is_absolute():
            raise ValueError("peer token file must be an absolute path")
        return value

    @field_validator("client_id", "chat_id")
    @classmethod
    def validate_identity(cls, value: str) -> str:
        if not value or value != value.strip() or len(value) > 128:
            raise ValueError("invalid peer identity")
        return value


class PeerToolConfig(Base):
    peers: dict[str, PeerEndpointConfig] = Field(default_factory=dict)

    @field_validator("peers")
    @classmethod
    def validate_names(cls, value: dict[str, PeerEndpointConfig]) -> dict[str, PeerEndpointConfig]:
        if any(not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", name) for name in value):
            raise ValueError("peer names must contain only lowercase letters, digits, hyphens or underscores")
        return value
