import pytest
from fastsocket import serializer, protocol
from fastsocket.protocol import ProtocolType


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


def test_protocol_create_event():
    event = protocol.create_event("ReceiveMessage", [{"user": "Ahmed", "text": "Hi"}])
    assert event["type"] == ProtocolType.EVENT
    assert event["event"] == "ReceiveMessage"
    assert len(event["arguments"]) == 1
    assert event["arguments"][0]["user"] == "Ahmed"


def test_protocol_create_ping_pong():
    assert protocol.create_ping() == {"type": ProtocolType.PING}
    assert protocol.create_pong() == {"type": ProtocolType.PONG}


def test_protocol_create_result_error():
    res = protocol.create_result("123", {"status": "ok"})
    assert res == {"type": ProtocolType.RESULT, "invocation_id": "123", "result": {"status": "ok"}}

    err = protocol.create_error("Bad room", "123")
    assert err == {"type": ProtocolType.ERROR, "error": "Bad room", "invocation_id": "123"}


def test_parse_message_valid():
    raw = '{"type": "invoke", "method": "SendMessage", "arguments": ["general", "Hello"]}'
    msg = protocol.parse_message(raw)
    assert msg["type"] == ProtocolType.INVOKE
    assert msg["method"] == "SendMessage"
    assert msg["arguments"] == ["general", "Hello"]


def test_parse_message_invalid():
    with pytest.raises(ValueError, match="Invalid JSON payload"):
        protocol.parse_message("not a json string")

    with pytest.raises(ValueError, match="Payload must be a JSON object"):
        protocol.parse_message('["not", "an", "object"]')

    with pytest.raises(ValueError, match="Missing 'type' in payload"):
        protocol.parse_message('{"method": "SendMessage"}')

    with pytest.raises(ValueError, match="Invoke payload missing 'method'"):
        protocol.parse_message('{"type": "invoke", "arguments": []}')
