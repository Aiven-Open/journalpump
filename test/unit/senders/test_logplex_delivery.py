from journalpump.senders.logplex import LogplexSender
from typing import Any
from unittest import mock

import json
import pytest
import requests


def _make_sender() -> LogplexSender:
    sender = LogplexSender(
        config={"logplex_log_input_url": "https://logplex.example/logs", "logplex_token": "token"},
        name="test-logplex",
        reader=mock.Mock(),
        stats=mock.Mock(),
        field_filter=None,
    )
    sender.session = mock.Mock()
    return sender


MESSAGES = [json.dumps({"MESSAGE": "hello"}).encode("utf-8")]


@pytest.mark.parametrize("status_code", [200, 204, 400])
def test_send_messages_advances_cursor_without_retry(status_code: int) -> None:
    sender = _make_sender()
    sender.session.post.return_value = mock.Mock(status_code=status_code)

    assert sender.send_messages(messages=MESSAGES, cursor="c")
    assert sender._sent_cursor == "c"  # pylint: disable=protected-access


@pytest.mark.parametrize(
    "outcome",
    [
        {"return_value": mock.Mock(status_code=503)},
        {"return_value": mock.Mock(status_code=429)},
        {"side_effect": requests.ConnectionError("connection refused")},
    ],
)
def test_send_messages_keeps_failed_batch_pending(outcome: dict[str, Any]) -> None:
    sender = _make_sender()
    sender.session.post.configure_mock(**outcome)

    with mock.patch.object(sender, "_backoff") as backoff:
        assert not sender.send_messages(messages=MESSAGES, cursor="c")

    backoff.assert_called_once_with()
    assert sender._sent_cursor is None  # pylint: disable=protected-access
