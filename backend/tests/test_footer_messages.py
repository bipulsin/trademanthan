from backend.routers.footer_messages import (
    DEFAULT_MESSAGES,
    MAX_MESSAGE_LEN,
    normalize_messages,
    public_payload,
)


def test_normalize_messages_pads_and_trims():
    out = normalize_messages(["  hello   world  ", None, "x" * (MAX_MESSAGE_LEN + 20)])
    assert out[0] == "hello world"
    assert out[1] == ""
    assert len(out[2]) == MAX_MESSAGE_LEN
    assert out[3] == ""
    assert len(out) == 4


def test_normalize_messages_caps_at_four():
    out = normalize_messages(["a", "b", "c", "d", "e"])
    assert out == ["a", "b", "c", "d"]


def test_public_payload_hides_empty_slots():
    payload = public_payload(DEFAULT_MESSAGES)
    assert payload["visible"] == [DEFAULT_MESSAGES[0]]
    assert payload["copyright"].startswith("(c) TradeWithCTO")
    assert payload["max_messages"] == 4
