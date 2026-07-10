import pytest
from fastsocket import serializer
from fastsocket import protocol
from fastsocket.protocol import MessageType


def test_serializer_dumps_loads():
    data = {"room": "general", "users": ["Ahmed", "Sara"], "count": 2}
    raw = serializer.dumps(data)
    assert isinstance(raw, str)
    parsed = serializer.loads(raw)
    assert parsed == data


def test_serializer_dumps_bytes():
    data = {"message": "hello"}
    raw_bytes = serializer.dumps_bytes(data)
    assert isinstance(raw_bytes, bytes)
    assert serializer.loads(raw_bytes) == data


def test_protocol_create_invocation():
    inv = protocol.create_invocation("ReceiveMessage", [{"user": "Ahmed", "text": "Hi"}])
    assert inv["type"] == MessageType.INVOCATION
    assert inv["target"] == "ReceiveMessage"
    assert len(inv["arguments"]) == 1
    assert inv["arguments"][0]["user"] == "Ahmed"
    assert "invocationId" not in inv  # fire-and-forget


def test_protocol_create_invocation_with_id():
    inv = protocol.create_invocation("SendMessage", ["hello"], invocation_id="abc123")
    assert inv["invocationId"] == "abc123"
    assert inv["type"] == MessageType.INVOCATION


def test_protocol_create_ping():
    assert protocol.create_ping() == {"type": MessageType.PING}


def test_protocol_create_close():
    close = protocol.create_close()
    assert close == {"type": MessageType.CLOSE}

    close_err = protocol.create_close(error="Server restarting", allow_reconnect=True)
    assert close_err["error"] == "Server restarting"
    assert close_err["allowReconnect"] is True


def test_protocol_create_completion():
    # Success with result
    comp = protocol.create_completion("123", result={"status": "ok"})
    assert comp == {
        "type": MessageType.COMPLETION,
        "invocationId": "123",
        "result": {"status": "ok"}
    }

    # Error
    comp_err = protocol.create_completion("123", error="Bad room")
    assert comp_err == {
        "type": MessageType.COMPLETION,
        "invocationId": "123",
        "error": "Bad room"
    }

    # No result, no error
    comp_void = protocol.create_completion("123")
    assert comp_void == {
        "type": MessageType.COMPLETION,
        "invocationId": "123"
    }


def test_parse_message_valid():
    raw = '{"type": 1, "target": "SendMessage", "arguments": ["general", "Hello"]}'
    msg = protocol.parse_message(raw)
    assert msg["type"] == MessageType.INVOCATION
    assert msg["target"] == "SendMessage"
    assert msg["arguments"] == ["general", "Hello"]


def test_parse_message_ping():
    raw = '{"type": 6}'
    msg = protocol.parse_message(raw)
    assert msg["type"] == MessageType.PING


def test_parse_message_invalid():
    with pytest.raises(ValueError, match="Invalid JSON payload"):
        protocol.parse_message("not a json string")

    with pytest.raises(ValueError, match="Payload must be a JSON object"):
        protocol.parse_message('["not", "an", "object"]')

    with pytest.raises(ValueError, match="Missing 'type' in payload"):
        protocol.parse_message('{"target": "SendMessage"}')

    with pytest.raises(ValueError, match="Invocation message missing 'target'"):
        protocol.parse_message('{"type": 1, "arguments": []}')
