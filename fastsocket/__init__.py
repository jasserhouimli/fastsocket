"""
FastSocket

SignalR-inspired real-time framework for FastAPI.
"""

from fastapi import FastAPI
from fastsocket.hub import Hub
from fastsocket.context import Context, AbortInvocation
from fastsocket.connection import Connection
from fastsocket.manager import ConnectionManager
from fastsocket.dependency import Depends
from fastsocket.scaling.redis import RedisBackplane


def include_hub(self: FastAPI, hub: Hub) -> None:
    """FastAPI extension method to mount and register a FastSocket Hub."""
    hub.register(self)


# Patch FastAPI class to enable app.include_hub(chat) SignalR style
FastAPI.include_hub = include_hub

__all__ = [
    "Hub",
    "Context",
    "AbortInvocation",
    "Connection",
    "ConnectionManager",
    "Depends",
    "RedisBackplane",
]
