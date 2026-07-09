"""
FastSocket Transport Protocol

Defines structures and builders for communication between Client and Server.
"""

from typing import Any, Dict, List, Optional, Union
from fastsocket import serializer


class ProtocolType:
    INVOKE = "invoke"
    EVENT = "event"
    PING = "ping"
    PONG = "pong"
    RESULT = "result"
    ERROR = "error"


def create_event(event_name: str, arguments: Optional[List[Any]] = None) -> Dict[str, Any]:
    """
    Construct an event payload sent from Server to Client.
    Example:
    {
        "type": "event",
        "event": "ReceiveMessage",
        "arguments": [...]
    }
    """
    if arguments is None:
        arguments = []
    if not isinstance(arguments, list):
        arguments = [arguments]
    return {
        "type": ProtocolType.EVENT,
        "event": event_name,
        "arguments": arguments
    }


def create_pong() -> Dict[str, Any]:
    """Construct a pong heartbeat payload."""
    return {"type": ProtocolType.PONG}


def create_ping() -> Dict[str, Any]:
    """Construct a ping heartbeat payload."""
    return {"type": ProtocolType.PING}


def create_result(invocation_id: str, result: Any) -> Dict[str, Any]:
    """Construct a result payload for an invocation."""
    return {
        "type": ProtocolType.RESULT,
        "invocation_id": invocation_id,
        "result": result
    }


def create_error(message: str, invocation_id: Optional[str] = None) -> Dict[str, Any]:
    """Construct an error payload."""
    payload: Dict[str, Any] = {
        "type": ProtocolType.ERROR,
        "error": message
    }
    if invocation_id:
        payload["invocation_id"] = invocation_id
    return payload


def parse_message(raw_data: Union[str, bytes]) -> Dict[str, Any]:
    """
    Parse and validate incoming raw message from client.
    Raises ValueError on invalid format.
    """
    try:
        data = serializer.loads(raw_data)
    except Exception as e:
        raise ValueError(f"Invalid JSON payload: {e}")

    if not isinstance(data, dict):
        raise ValueError("Payload must be a JSON object")

    msg_type = data.get("type")
    if not msg_type:
        raise ValueError("Missing 'type' in payload")

    if msg_type == ProtocolType.INVOKE:
        if "method" not in data:
            raise ValueError("Invoke payload missing 'method' field")
        if "arguments" not in data or not isinstance(data["arguments"], (list, dict)):
            data["arguments"] = []
    elif msg_type not in (ProtocolType.PING, ProtocolType.PONG):
        pass

    return data
