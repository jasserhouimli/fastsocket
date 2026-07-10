"""
FastSocket Hub Protocol

SignalR-aligned message types and builders for client-server communication.
Uses numeric message types matching the SignalR Hub Protocol specification.
"""

from enum import IntEnum
from typing import Any, Dict, List, Optional, Union
from fastsocket import serializer


class MessageType(IntEnum):
    """SignalR Hub Protocol message types."""
    INVOCATION = 1
    COMPLETION = 3
    PING = 6
    CLOSE = 7


def create_invocation(
    target: str,
    arguments: Optional[List[Any]] = None,
    invocation_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Construct an Invocation message (type 1).
    Used for both client-to-server method calls and server-to-client event pushes.
    If invocation_id is provided, the recipient is expected to send a Completion back.
    """
    msg: Dict[str, Any] = {
        "type": MessageType.INVOCATION,
        "target": target,
        "arguments": arguments if arguments is not None else []
    }
    if invocation_id is not None:
        msg["invocationId"] = invocation_id
    return msg


def create_completion(
    invocation_id: str,
    result: Any = None,
    error: Optional[str] = None
) -> Dict[str, Any]:
    """
    Construct a Completion message (type 3).
    Sent in response to an Invocation that had an invocationId.
    Contains either a result or an error, never both.
    """
    msg: Dict[str, Any] = {
        "type": MessageType.COMPLETION,
        "invocationId": invocation_id
    }
    if error is not None:
        msg["error"] = error
    elif result is not None:
        msg["result"] = result
    return msg


def create_ping() -> Dict[str, Any]:
    """Construct a Ping message (type 6). One-way keep-alive, no response expected."""
    return {"type": MessageType.PING}


def create_close(
    error: Optional[str] = None,
    allow_reconnect: bool = False
) -> Dict[str, Any]:
    """
    Construct a Close message (type 7).
    Sent by the server before closing the connection.
    """
    msg: Dict[str, Any] = {"type": MessageType.CLOSE}
    if error is not None:
        msg["error"] = error
    if allow_reconnect:
        msg["allowReconnect"] = True
    return msg


def parse_message(raw_data: Union[str, bytes]) -> Dict[str, Any]:
    """
    Parse and validate an incoming raw message from the client.
    Raises ValueError on invalid format.
    """
    try:
        data = serializer.loads(raw_data)
    except Exception as e:
        raise ValueError(f"Invalid JSON payload: {e}")

    if not isinstance(data, dict):
        raise ValueError("Payload must be a JSON object")

    msg_type = data.get("type")
    if msg_type is None:
        raise ValueError("Missing 'type' in payload")

    if msg_type == MessageType.INVOCATION:
        if "target" not in data:
            raise ValueError("Invocation message missing 'target' field")
        if "arguments" not in data or not isinstance(data["arguments"], (list, dict)):
            data["arguments"] = []

    return data
