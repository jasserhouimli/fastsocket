"""
FastSocket

SignalR-inspired real-time framework for FastAPI.
"""

from fastsocket.hub import Hub, mount_hub
from fastsocket.context import Context, AbortInvocation
from fastsocket.connection import Connection
from fastsocket.manager import ConnectionManager
from fastsocket.auth import JwtAuth
from fastsocket.scaling.redis import RedisBackplane
from fastsocket.protocol import MessageType

# Re-export FastAPI's Depends for convenience
try:
    from fastapi.params import Depends
except ImportError:  # pragma: no cover
    pass

__all__ = [
    "Hub",
    "mount_hub",
    "Context",
    "AbortInvocation",
    "Connection",
    "ConnectionManager",
    "JwtAuth",
    "Depends",
    "RedisBackplane",
    "MessageType",
]
