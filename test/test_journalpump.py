from .data import GCP_PRIVATE_KEY
from .util import make_cursor
from botocore.stub import Stubber
from collections import OrderedDict
from collections.abc import Mapping
from datetime import datetime, UTC
from journalpump import senders
from journalpump.journalpump import (
    _5_MB,
    CHUNK_SIZE,
    FieldFilter,
    JournalObject,
    JournalObjectHandler,
    JournalPump,
    JournalReader,
    Match,
    MatchOperation,
    PumpReader,
    UnitLogLevel,
)
from journalpump.senders.aws_cloudwatch import AWSCloudWatchSender, MAX_INIT_TRIES
from journalpump.senders.base import MAX_KAFKA_MESSAGE_SIZE, MsgBuffer, SenderInitializationError
from journalpump.senders.elasticsearch_opensearch_sender import ElasticsearchSender, OpenSearchSender
from journalpump.senders.google_cloud_logging import GoogleCloudLoggingSender
from journalpump.senders.kafka_sender import KafkaSender
from journalpump.senders.logplex import LogplexSender
from journalpump.senders.rsyslog import RsyslogSender
from journalpump.types import LOG_SEVERITY_MAPPING
from journalpump.util import default_json_serialization
from pathlib import Path
from pytest import LogCaptureFixture
from pytest_mock import MockerFixture
from systemd import journal
from time import sleep
from typing import Any
from unittest import mock, TestCase

import botocore.session
import json
import logging
import os
import pytest
import responses
import signal
import time

# NOTE: make sure to use google-re >= 1.1 if this is enabled.
if os.environ.get("USE_RE2"):
    import re2 as re
else:
    import re


def test_journalpump_init(tmp_path: Path) -> None:  # pylint: disable=too-many-statements
    # Logplex sender
    journalpump_path = tmp_path / "journalpump.json"
    config = {
        "field_filters": {"filter_a": {"fields": ["message"]}},
        "readers": {
            "foo": {
                "senders": {
                    "bar": {
                        "field_filter": "filter_a",
                        "logplex_token": "foo",
                        "logplex_log_input_url": "http://logplex.com",
                        "output_type": "logplex",
                    },
                },
            },
        },
    }

    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    a = JournalPump(journalpump_path)

    assert len(a.field_filters) == 1
    assert len(a.readers) == 1
    for rn, r in a.readers.items():
        assert rn == "foo"
        with mock.patch.object(PumpReader, "has_persistent_files", return_value=True):
            r.create_journald_reader_if_missing()
        assert len(r.senders) == 1
        r.running = False
        for sn, s in r.senders.items():
            assert sn == "bar"
            s.running = False
            s.join()
            assert isinstance(s, LogplexSender)
            assert s.field_filter is not None
            assert s.field_filter.name == "filter_a"
            assert s.field_filter.fields == ["message"]

    # Kafka sender
    config = {
        "readers": {
            "foo": {
                "senders": {
                    "bar": {
                        "output_type": "kafka",
                        "logplex_token": "foo",
                        "kafka_address": "localhost",
                        "kafka_topic": "foo",
                    },
                },
            },
        },
    }
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    a = JournalPump(journalpump_path)

    assert len(a.readers) == 1
    for rn, r in a.readers.items():
        assert rn == "foo"
        with mock.patch.object(PumpReader, "has_persistent_files", return_value=True):
            r.create_journald_reader_if_missing()
        assert len(r.senders) == 1
        r.running = False
        for sn, s in r.senders.items():
            assert sn == "bar"
            s.running = False
            s.join()
            assert isinstance(s, KafkaSender)

    # Elasticsearch sender
    config = {
        "readers": {
            "foo": {
                "senders": {
                    "bar": {
                        "output_type": "elasticsearch",
                        "elasticsearch_url": "https://foo.aiven.io",
                        "elasticsearch_index_prefix": "fooprefix",
                    },
                },
            },
        },
    }
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    a = JournalPump(journalpump_path)

    assert len(a.readers) == 1
    for rn, r in a.readers.items():
        assert rn == "foo"
        with mock.patch.object(PumpReader, "has_persistent_files", return_value=True):
            r.create_journald_reader_if_missing()
        assert len(r.senders) == 1
        r.running = False
        for sn, s in r.senders.items():
            assert sn == "bar"
            s.running = False
            s.join()
            assert isinstance(s, ElasticsearchSender)

    # rsyslog sender
    config = {
        "readers": {
            "foo": {
                "senders": {
                    "bar": {
                        "output_type": "rsyslog",
                        "rsyslog_server": "127.0.0.1",
                        "rsyslog_port": 514,
                    },
                },
            },
        },
    }
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    a = JournalPump(journalpump_path)

    assert len(a.readers) == 1
    for rn, r in a.readers.items():
        assert rn == "foo"
        with mock.patch.object(PumpReader, "has_persistent_files", return_value=True):
            r.create_journald_reader_if_missing()
        assert len(r.senders) == 1
        r.running = False
        for sn, s in r.senders.items():
            assert sn == "bar"
            s.running = False
            s.join()
            assert isinstance(s, RsyslogSender)

    # AWS CloudWatch sender
    config = {
        "readers": {
            "foo": {
                "senders": {
                    "bar": {
                        "output_type": "aws_cloudwatch",
                        "aws_cloudwatch_log_group": "group",
                        "aws_cloudwatch_log_stream": "stream",
                        "aws_region": "us-east-1",
                        "aws_access_key_id": "key",
                        "aws_secret_access_key": "secret",
                    }
                }
            }
        }
    }
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    a = JournalPump(journalpump_path)

    assert len(a.readers) == 1
    for rn, r in a.readers.items():
        assert rn == "foo"
        mock_session = mock.MagicMock(spec=botocore.session.Session)
        mock_session.create_client = mock.Mock()
        with (
            mock.patch("botocore.session.get_session", return_value=mock_session),
            mock.patch.object(PumpReader, "has_persistent_files", return_value=True),
        ):
            r.create_journald_reader_if_missing()
            assert len(r.senders) == 1
            mock_session.create_client.assert_called_once_with(
                "logs",
                region_name="us-east-1",
                aws_access_key_id="key",
                aws_secret_access_key="secret",
            )
        r.running = False
        for sn, s in r.senders.items():
            assert sn == "bar"
            s.running = False
            s.join()
            assert isinstance(s, AWSCloudWatchSender)

    # Google Cloud Logging sender
    config = {
        "readers": {
            "foo": {
                "senders": {
                    "bar": {
                        "output_type": "google_cloud_logging",
                        "google_cloud_logging_project_id": "project-id",
                        "google_cloud_logging_log_id": "log-id",
                        "google_service_account_credentials": {
                            "type": "service_account",
                            "project_id": "project-id",
                            "private_key_id": "abcdefg",
                            "private_key": GCP_PRIVATE_KEY,
                            "client_email": "test@project-id.iam.gserviceaccount.com",
                            "client_id": "123456789",
                            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
                            "token_uri": "https://oauth2.googleapis.com/token",
                            "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
                            "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/test%40project-id.iam.gserviceaccount.com",  # pylint:disable=line-too-long
                        },
                    }
                }
            }
        }
    }
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    a = JournalPump(journalpump_path)

    assert len(a.readers) == 1
    for rn, r in a.readers.items():
        assert rn == "foo"
        with mock.patch.object(PumpReader, "has_persistent_files", return_value=True):
            r.create_journald_reader_if_missing()
        assert len(r.senders) == 1
        r.running = False
        for sn, s in r.senders.items():
            assert sn == "bar"
            s.running = False
            s.join()
            assert isinstance(s, GoogleCloudLoggingSender)


def test_pump_reader_get_next_includes_seqnum() -> None:
    reader = PumpReader()
    cursor = "s=abc;i=1f4;b=def;m=123;t=456;x=789"
    expected_seqnum = 0x1F4  # decimal 500
    entry_data = {"MESSAGE": b"hello", "__REALTIME_TIMESTAMP": b"1000000"}

    with (
        mock.patch.object(journal.Reader, "_next", return_value=True),
        mock.patch.object(journal.Reader, "_get_all", return_value=entry_data),
        mock.patch.object(reader, "_get_realtime", return_value=1000000),
        mock.patch.object(reader, "_get_cursor", return_value=cursor),
    ):
        result = reader.get_next()

    assert result is not None
    assert "__SEQNUM" in result.entry
    assert result.entry["__SEQNUM"] == expected_seqnum
    assert isinstance(result.entry["__SEQNUM"], int)


@pytest.mark.parametrize(
    "cursor",
    [
        "s=abc;b=def;m=123;t=456;x=789",  # no i= field
        "s=abc;i=;b=def;m=123;t=456;x=789",  # empty i= value
        "s=abc;i=xyz;b=def;m=123;t=456;x=789",  # non-hex i= value
    ],
)
def test_pump_reader_get_next_seqnum_missing_or_invalid(cursor: str) -> None:
    reader = PumpReader()
    entry_data = {"MESSAGE": b"hello", "__REALTIME_TIMESTAMP": b"1000000"}

    with (
        mock.patch.object(journal.Reader, "_next", return_value=True),
        mock.patch.object(journal.Reader, "_get_all", return_value=entry_data),
        mock.patch.object(reader, "_get_realtime", return_value=1000000),
        mock.patch.object(reader, "_get_cursor", return_value=cursor),
    ):
        result = reader.get_next()

    assert result is not None
    assert "__SEQNUM" not in result.entry


def test_journal_reader_tagging(tmp_path: Path) -> None:
    config = {
        "readers": {
            "system": {
                "journal_flags": ["SYSTEM"],
                "searches": [
                    {
                        "name": "kernel.cpu.temperature",
                        "fields": {
                            "MESSAGE": r"(?P<cpu>CPU\d+): .*temperature.*",
                            "SYSLOG_IDENTIFIER": r"^(?P<from>.*)$",
                            "PRIORITY": r"^(?P<level>[0-4])$",  # emergency, alert, critical, error
                            "SYSLOG_FACILITY": r"^0$",  # kernel only
                        },
                        "tags": {"section": "cputemp"},
                    },
                    {
                        "name": "noresults",
                        "fields": {
                            "MESSAGE": "(?P<msg>.*)",
                            "nosuchfield": ".*",
                        },
                    },
                ],
            },
        },
    }
    journalpump_path = tmp_path / "journalpump.json"
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    pump = JournalPump(journalpump_path)
    reader = pump.readers["system"]

    # Mocking stats object
    stats_mock = mock.MagicMock()

    # matching entry
    entry = JournalObject(
        entry={
            "MESSAGE": "CPU0: Core temperature above threshold, cpu clock throttled (total events = 1)",
            "PRIORITY": 2,
            "SYSLOG_FACILITY": "0",
            "SYSLOG_IDENTIFIER": "kernel",
        }
    )
    with mock.patch("time.perf_counter") as mock_perf_counter, mock.patch.object(reader, "stats", stats_mock):
        mock_perf_counter.side_effect = [0, 11, 0, 1, 2, 3, 4, 5]
        result = reader.perform_searches(entry)
    expected = {
        "kernel.cpu.temperature": {
            "cpu": "CPU0",
            "from": "kernel",
            "level": "2",
            "section": "cputemp",
        }
    }
    assert result == expected
    stats_mock.gauge.assert_called_once_with(
        metric="journal.perform_search_regex_duration", value=11, tags={"reader": "system", "regex": "^(?P<from>.*)$"}
    )

    # some fields are not matching
    entry = JournalObject(
        entry={
            "MESSAGE": "CPU1: on fire",
            "PRIORITY": 1,
            "SYSLOG_FACILITY": "0",
            "SYSLOG_IDENTIFIER": "kernel",
        }
    )
    result = reader.perform_searches(entry)
    assert result == {}


def test_journal_reader_message_lazy_check(tmp_path: Path) -> None:
    config = {
        "readers": {
            "system": {
                "journal_flags": ["SYSTEM"],
                "searches": [
                    {
                        "name": "kernel.cpu.temperature",
                        "fields": {
                            "MESSAGE": r"(?P<cpu>CPU\d+): .*temperature.*",
                            "SYSLOG_IDENTIFIER": r"^(?P<from>.*)$",
                            "PRIORITY": r"^(?P<level>[0-4])$",  # emergency, alert, critical, error
                            "SYSLOG_FACILITY": r"^0$",  # kernel only
                        },
                        "tags": {"section": "cputemp"},
                    },
                ],
            },
        },
    }
    journalpump_path = tmp_path / "journalpump.json"
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    pump = JournalPump(journalpump_path)
    reader = pump.readers["system"]
    bad_re = mock.MagicMock()
    bad_re.search.side_effect = ValueError("Should not check MESSAGE")
    reader.searches[0]["fields"]["MESSAGE"] = bad_re

    # not matching entry: priority
    entry = JournalObject(
        entry={
            "MESSAGE": "CPU0: Core temperature above threshold, cpu clock throttled (total events = 1)",
            "PRIORITY": 5,
            "SYSLOG_FACILITY": "0",
            "SYSLOG_IDENTIFIER": "kernel",
        }
    )
    result = reader.perform_searches(entry)
    assert result == {}
    bad_re.search.assert_not_called()


ENTRY_EQUAL: dict[str, Any] = {"MY_KEY": "my_value"}
ENTRY_DIFFERENT: dict[str, Any] = {"MY_KEY": "other"}
ENTRY_WITHOUT_KEY: dict[str, Any] = {"NOT_KEY": "my_value"}


@pytest.mark.parametrize(
    "config",
    [
        {},
        {"match_key": ""},
        {"match_value": "my_value"},
        {"match_operation": None},
        {"match_key": None, "match_operation": None},
    ],
)
def test_match_from_config_without_match_key_is_none(config: dict[str, Any]) -> None:
    assert Match.from_config(config) is None


def test_match_operation_values() -> None:
    assert [op.value for op in MatchOperation] == ["eq", "ne", "exists", "not_exists"]


@pytest.mark.parametrize(
    ("operation", "match_value", "entry", "matched"),
    [
        ("eq", "my_value", ENTRY_EQUAL, True),
        ("eq", "my_value", ENTRY_DIFFERENT, False),
        ("eq", "my_value", ENTRY_WITHOUT_KEY, False),
        ("eq", None, ENTRY_EQUAL, False),
        ("eq", None, ENTRY_DIFFERENT, False),
        ("eq", None, ENTRY_WITHOUT_KEY, True),
        ("eq", None, {"MY_KEY": None}, True),
        ("ne", "my_value", ENTRY_EQUAL, False),
        ("ne", "my_value", ENTRY_DIFFERENT, True),
        ("ne", "my_value", ENTRY_WITHOUT_KEY, True),
        ("ne", None, ENTRY_EQUAL, True),
        ("ne", None, ENTRY_DIFFERENT, True),
        ("ne", None, ENTRY_WITHOUT_KEY, False),
        ("exists", None, ENTRY_EQUAL, True),
        ("exists", None, ENTRY_DIFFERENT, True),
        ("exists", None, ENTRY_WITHOUT_KEY, False),
        ("exists", None, {"MY_KEY": None}, True),
        ("not_exists", None, ENTRY_EQUAL, False),
        ("not_exists", None, ENTRY_DIFFERENT, False),
        ("not_exists", None, ENTRY_WITHOUT_KEY, True),
        ("not_exists", None, {"MY_KEY": None}, False),
    ],
)
def test_match_check(operation: str, match_value: str | None, entry: dict[str, Any], matched: bool) -> None:
    match = Match(key="MY_KEY", value=match_value, operation=MatchOperation(operation))
    assert match.check(entry) is matched


@pytest.mark.parametrize("entry", [ENTRY_EQUAL, ENTRY_DIFFERENT, ENTRY_WITHOUT_KEY])
def test_match_check_default_operation_is_eq(entry: dict[str, Any]) -> None:
    assert Match(key="MY_KEY", value="my_value").check(entry) is (entry == ENTRY_EQUAL)


@pytest.mark.parametrize("entry", [ENTRY_EQUAL, ENTRY_DIFFERENT, ENTRY_WITHOUT_KEY])
def test_match_check_value_less_operations_are_equivalent(entry: dict[str, Any]) -> None:
    eq_none = Match(key="MY_KEY", operation=MatchOperation.EQ)
    ne_none = Match(key="MY_KEY", operation=MatchOperation.NE)
    exists = Match(key="MY_KEY", operation=MatchOperation.EXISTS)
    not_exists = Match(key="MY_KEY", operation=MatchOperation.NOT_EXISTS)
    assert eq_none.check(entry) is not_exists.check(entry)
    assert ne_none.check(entry) is exists.check(entry)


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ({"match_key": "MY_KEY"}, Match(key="MY_KEY")),
        ({"match_key": "MY_KEY", "match_operation": None}, Match(key="MY_KEY")),
        ({"match_key": "MY_KEY", "match_value": "v", "match_operation": None}, Match(key="MY_KEY", value="v")),
        ({"match_key": "MY_KEY", "match_value": "v", "match_operation": "eq"}, Match(key="MY_KEY", value="v")),
        (
            {"match_key": "MY_KEY", "match_value": "v", "match_operation": "ne"},
            Match(key="MY_KEY", value="v", operation=MatchOperation.NE),
        ),
        (
            {"match_key": "MY_KEY", "match_operation": "ne"},
            Match(key="MY_KEY", operation=MatchOperation.NE),
        ),
        (
            {"match_key": "MY_KEY", "match_operation": "exists", "match_value": None},
            Match(key="MY_KEY", operation=MatchOperation.EXISTS),
        ),
        (
            {"match_key": "MY_KEY", "match_operation": "not_exists"},
            Match(key="MY_KEY", operation=MatchOperation.NOT_EXISTS),
        ),
    ],
)
def test_match_from_config(config: dict[str, Any], expected: Match) -> None:
    assert Match.from_config(config) == expected


INVALID_MATCH_CONFIGS = [
    pytest.param({"match_key": "K", "match_operation": "negate"}, "invalid match_operation", id="unknown-operation"),
    pytest.param({"match_key": "K", "match_operation": "EQ"}, "invalid match_operation", id="wrong-case"),
    pytest.param({"match_key": "K", "match_operation": True}, "invalid match_operation", id="bool-operation"),
    pytest.param({"match_key": "K", "match_operation": 1}, "invalid match_operation", id="int-operation"),
    pytest.param({"match_key": "K", "match_operation": ["eq"]}, "invalid match_operation", id="list-operation"),
    pytest.param({"match_operation": "eq"}, "needs match_key", id="eq-without-key"),
    pytest.param({"match_operation": "exists", "match_key": ""}, "needs match_key", id="exists-empty-key"),
    pytest.param({"match_operation": "not_exists", "match_value": "v"}, "needs match_key", id="not-exists-without-key"),
    pytest.param({"match_key": "K", "match_operation": "exists", "match_value": "v"}, "does not take", id="exists-value"),
    pytest.param(
        {"match_key": "K", "match_operation": "not_exists", "match_value": "v"}, "does not take", id="not-exists-value"
    ),
]


@pytest.mark.parametrize(("config", "error"), INVALID_MATCH_CONFIGS)
def test_match_from_config_rejects_invalid_config(config: dict[str, Any], error: str) -> None:
    with pytest.raises(ValueError, match=error):
        Match.from_config(config)


def test_journal_reader_can_filter_by_ne_match_operation() -> None:
    journal_reader = JournalReader(
        name="foo",
        config={"match_key": "MY_KEY", "match_value": "my_value", "match_operation": "ne"},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    assert not journal_reader.check_match({"MY_KEY": "my_value"})
    assert journal_reader.check_match({"MY_KEY": "not_value"})
    assert journal_reader.check_match({})


@pytest.mark.parametrize(("config", "error"), INVALID_MATCH_CONFIGS)
def test_journal_reader_rejects_invalid_match_operation(config: dict[str, Any], error: str) -> None:
    with pytest.raises(ValueError, match=error):
        JournalReader(name="foo", config=config, field_filters={}, geoip=None, stats=mock.Mock(), searches=[])


def _make_pump(tmp_path: Path, config: dict[str, Any]) -> JournalPump:
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    return JournalPump(journalpump_path)


def test_journal_pump_can_filter_by_ne_match_operation(tmp_path: Path) -> None:
    pump = _make_pump(tmp_path, {"match_key": "MY_KEY", "match_value": "my_value", "match_operation": "ne", "readers": {}})

    assert not pump.check_match({"MY_KEY": "my_value"})
    assert pump.check_match({"MY_KEY": "not_value"})


def test_journal_pump_null_match_operation_is_eq(tmp_path: Path) -> None:
    pump = _make_pump(tmp_path, {"match_key": "MY_KEY", "match_value": "my_value", "match_operation": None, "readers": {}})

    assert pump.match == Match(key="MY_KEY", value="my_value")
    assert pump.check_match({"MY_KEY": "my_value"})
    assert not pump.check_match({"MY_KEY": "not_value"})


def test_journal_pump_keeps_its_match_when_a_reload_rejects_it(tmp_path: Path) -> None:
    config: dict[str, Any] = {"match_key": "MY_KEY", "match_value": "my_value", "match_operation": "ne", "readers": {}}
    pump = _make_pump(tmp_path, config)

    pump.config = {**config, "match_key": "OTHER_KEY", "match_value": "other", "match_operation": "bogus"}
    with pytest.raises(ValueError, match="invalid match_operation"):
        pump.handle_new_config()

    assert pump.match == Match(key="MY_KEY", value="my_value", operation=MatchOperation.NE)


def test_journal_pump_replaces_its_match_when_a_reload_changes_it(tmp_path: Path) -> None:
    config: dict[str, Any] = {"match_key": "MY_KEY", "match_value": "my_value", "match_operation": "ne", "readers": {}}
    pump = _make_pump(tmp_path, config)
    assert not pump.check_match({"MY_KEY": "my_value"})

    pump.config = {**config, "match_operation": "eq"}
    pump.handle_new_config()

    assert pump.match == Match(key="MY_KEY", value="my_value")
    assert pump.check_match({"MY_KEY": "my_value"})
    assert not pump.check_match({"MY_KEY": "not_value"})


@pytest.mark.parametrize(("config", "error"), INVALID_MATCH_CONFIGS)
def test_journal_pump_rejects_invalid_top_level_match_on_reload_and_leaves_readers_alone(
    tmp_path: Path, config: dict[str, Any], error: str
) -> None:
    pump = _make_pump(tmp_path, {"readers": {"a": {"senders": {}}, "b": {"senders": {}}}})
    readers = dict(pump.readers)

    pump.config = {**config, "readers": {"a": {"senders": {}}}}
    with pytest.raises(ValueError, match=f"Top level: .*{error}"):
        pump.handle_new_config()

    assert pump.readers == readers
    assert pump.match is None
    assert not pump.stale_readers


@pytest.mark.parametrize(("config", "error"), INVALID_MATCH_CONFIGS)
def test_journal_pump_rejects_invalid_reader_match_on_reload_and_leaves_readers_alone(
    tmp_path: Path, config: dict[str, Any], error: str
) -> None:
    pump = _make_pump(tmp_path, {"readers": {"a": {"senders": {}}, "b": {"senders": {}}}})
    readers = dict(pump.readers)

    pump.config = {"readers": {"a": {"senders": {}}, "b": config}}
    with pytest.raises(ValueError, match=f"Reader 'b': .*{error}"):
        pump.handle_new_config()

    assert pump.readers == readers
    assert not pump.stale_readers


def test_journal_reader_can_filter_by_match_key() -> None:
    journal_reader = JournalReader(
        name="foo",
        config={"match_key": "MY_KEY", "match_value": "my_value"},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    assert journal_reader.check_match({"MY_KEY": "my_value"})
    assert not journal_reader.check_match({"MY_KEY": "not_value"})


def test_journal_reader_accepts_a_missing_match_value_in_config() -> None:
    journal_reader = JournalReader(
        name="foo",
        config={"match_key": "MY_KEY"},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    assert journal_reader.check_match({"MY_KEY": None})
    assert not journal_reader.check_match({"MY_KEY": "something"})


def test_journal_reader_accepts_a_missing_match_key_and_value_in_config() -> None:
    journal_reader = JournalReader(
        name="foo",
        config={},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    assert journal_reader.check_match({"MY_KEY": None})
    assert journal_reader.check_match({"MY_KEY": "my_value"})


@pytest.mark.parametrize("matching", [True, False])
def test_journal_object_can_filter_by_match_key_on_the_reader(matching: bool) -> None:
    reader = JournalReader(
        name="foo",
        config={"match_key": "MY_KEY", "match_value": "my_value"},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    sender = mock.Mock()
    sender.field_filter = FieldFilter("filter_a", {"fields": ["MESSAGE"]})
    sender.extra_field_values = {}
    sender.msg_buffer = MsgBuffer()
    sender.unit_log_levels = None
    reader.senders = {"my_sender": sender}
    jobject = JournalObject(
        entry=OrderedDict(MESSAGE="Hello", REALTIME_TIMESTAMP=1, MY_KEY="my_value" if matching else "not_value"),
        cursor="10",
    )
    pump = mock.Mock()
    handler = JournalObjectHandler(jobject, reader, pump)
    assert handler.process()[0] is True
    sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in sender.msg_buffer.messages]
    if matching:
        assert sender_a_msgs == [({"MESSAGE": "Hello"}, "10")]
    else:
        assert sender_a_msgs == []


class TestFieldFilter(TestCase):
    def test_whitelist(self) -> None:
        ff = FieldFilter("test", {"fields": ["_foo", "BAR"]})
        data = {"Foo": "a", "_bar": "b", "_zob": "c"}
        assert ff.filter_fields(data) == {"Foo": "a", "_bar": "b"}
        assert data == {"Foo": "a", "_bar": "b", "_zob": "c"}

    def test_blacklist(self) -> None:
        ff = FieldFilter("test", {"type": "blacklist", "fields": ["_foo"]})
        data = {"Foo": "a", "_bar": "b", "_zob": "c"}
        assert ff.filter_fields(data) == {"_bar": "b", "_zob": "c"}
        assert data == {"Foo": "a", "_bar": "b", "_zob": "c"}


class TestSecretFilter(TestCase):
    def setUp(self) -> None:
        self.sender_a = mock.Mock()
        self.sender_a.field_filter = FieldFilter("filter_a", {"fields": ["MESSAGE"]})
        self.sender_a.msg_buffer = MsgBuffer()
        self.sender_a.extra_field_values = {}
        self.sender_a.unit_log_levels = None
        self.pump = mock.Mock()
        self.reader = mock.Mock()
        self.reader.senders = {"sender_a": self.sender_a}
        self.reader.secret_filters = [
            {"pattern": "(.*?\\s?)(SECRET)(\\s?.*)", "replacement": "\\1[REDACTED]\\3"},
            {
                "pattern": "(.*?\\s?)(SECOND)(\\s?.*)",
                "replacement": "\\1[REDACTED TOO]\\3",
            },
            {
                "pattern": "(.*?\\s?)(THIRD)(\\s?.*)",
                "replacement": "\\3[REDACTED TOO]\\1",
            },
        ]
        self.reader.secret_filter_metrics = True
        self.reader.secret_filter_matches = 0

        for i, _ in enumerate(self.reader.secret_filters):
            self.reader.secret_filters[i]["compiled_pattern"] = re.compile(self.reader.secret_filters[i]["pattern"])

        self.reader_b = mock.Mock()
        self.reader_b.senders = {"sender_a": self.sender_a}
        self.reader_b.secret_filters = []
        self.reader_b.secret_filter_metrics = True
        self.reader_b.secret_filter_matches = 0

        self.reader_c = mock.Mock()
        self.reader_c.senders = {"sender_a": self.sender_a}
        self.reader_c.secret_filters = [
            {"pattern": "SECRET", "replacement": "[REDACTED]"},
            {"pattern": "SECOND", "replacement": "[REDACTED TOO]"},
        ]
        for i, _ in enumerate(self.reader_c.secret_filters):
            self.reader_c.secret_filters[i]["compiled_pattern"] = re.compile(self.reader_c.secret_filters[i]["pattern"])
        self.reader_c.secret_filter_metrics = True
        self.reader_c.secret_filter_matches = 0

    # Simple regex mode
    def test_secret_at_end_simple(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="This is a field with a trailing SECRET",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader_c, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "This is a field with a trailing [REDACTED]"},
            "10",
        ) in sender_a_msgs

    def test_secret_in_middle_simple(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="This is a field with a SECRET data in the middle",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader_c, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "This is a field with a [REDACTED] data in the middle"},
            "10",
        ) in sender_a_msgs

    def test_secret_at_start_simple(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="SECRET message with sensitive data at the start",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader_c, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "[REDACTED] message with sensitive data at the start"},
            "10",
        ) in sender_a_msgs

    def test_no_secret_simple(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(MESSAGE="message with no sensitive data", b=2, c=3, REALTIME_TIMESTAMP=1),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader_c, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert ({"MESSAGE": "message with no sensitive data"}, "10") in sender_a_msgs

    # Redact more than one secret in a string
    def test_multi_secret_simple(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="SECRET message with sensitive SECOND at the start",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader_c, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "[REDACTED] message with sensitive [REDACTED TOO] at the start"},
            "10",
        ) in sender_a_msgs

    # Complex regex mode
    def test_secret_at_end(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="This is a field with a trailing SECRET",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "This is a field with a trailing [REDACTED]"},
            "10",
        ) in sender_a_msgs

    def test_secret_in_middle(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="This is a field with a SECRET data in the middle",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "This is a field with a [REDACTED] data in the middle"},
            "10",
        ) in sender_a_msgs

    def test_secret_at_start(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="SECRET message with sensitive data at the start",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "[REDACTED] message with sensitive data at the start"},
            "10",
        ) in sender_a_msgs

    def test_multi_secret(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="SECRET message with sensitive SECOND at the start",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "[REDACTED] message with sensitive [REDACTED TOO] at the start"},
            "10",
        ) in sender_a_msgs

    def test_multi_secret_restructure(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE=" and has been rearranged to make senseTHIRDThis message has a ",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "This message has a [REDACTED TOO] and has been rearranged to make sense"},
            "10",
        ) in sender_a_msgs

    def test_no_secret(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(MESSAGE="message with no sensitive data", b=2, c=3, REALTIME_TIMESTAMP=1),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert ({"MESSAGE": "message with no sensitive data"}, "10") in sender_a_msgs

    def test_empty_secret_filters(self) -> None:
        jobject = JournalObject(
            entry=OrderedDict(
                MESSAGE="testing config with no secret filters",
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
            ),
            cursor="10",
        )
        handler = JournalObjectHandler(jobject, self.reader_b, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert (
            {"MESSAGE": "testing config with no secret filters"},
            "10",
        ) in sender_a_msgs

    def test_ex_not_a_list(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            _ = JournalReader(
                name="test",
                config={"secret_filters": {}},
                field_filters={},
                geoip=None,
                stats=None,
                searches=[],
            )
            self.assertTrue("must be a list" in str(ctx.exception))

    def test_ex_no_pattern(self) -> None:
        secret_filters = self.reader.secret_filters
        del secret_filters[0]["pattern"]
        with self.assertRaises(ValueError) as ctx:
            _ = JournalReader(
                name="test",
                config={"secret_filters": secret_filters},
                field_filters={},
                geoip=None,
                stats=None,
                searches=[],
            )
            self.assertTrue("missing field 'pattern'" in str(ctx.exception))

    def test_ex_no_replacement(self) -> None:
        secret_filters = self.reader.secret_filters
        del secret_filters[0]["replacement"]
        with self.assertRaises(ValueError) as ctx:
            _ = JournalReader(
                name="test",
                config={"secret_filters": secret_filters},
                field_filters={},
                geoip=None,
                stats=None,
                searches=[],
            )
            self.assertTrue("missing field 'replacement'" in str(ctx.exception))

    def test_ex_invalid_regex(self) -> None:
        secret_filters = self.reader.secret_filters
        secret_filters[0]["pattern"] = "["
        with self.assertRaises(ValueError) as ctx:
            _ = JournalReader(
                name="test",
                config={"secret_filters": secret_filters},
                field_filters={},
                geoip=None,
                stats=None,
                searches=[],
            )
            self.assertTrue("invalid regex" in str(ctx.exception))


class TestUnitLogLevels(TestCase):
    def test_empty(self) -> None:
        log_level = "INFO"
        ll = UnitLogLevel("test", [{"service_glob": "unit-a", "log_level": log_level}])
        data = {
            "Foo": "bar",
            "PRIORITY": LOG_SEVERITY_MAPPING[log_level],
            "SYSTEMD_UNIT": "unit-b",
        }
        assert ll.filter_by_level(data) == data

    def test_empty_log_levels(self) -> None:
        log_level = "INFO"
        ll = UnitLogLevel("test", [])
        data = {"Foo": "bar", "PRIORITY": LOG_SEVERITY_MAPPING[log_level], "SYSTEMD_UNIT": "unit-b"}
        assert ll.filter_by_level(data) == data

    def test_matching_level(self) -> None:
        log_level = "INFO"
        ll = UnitLogLevel("test", [{"service_glob": "unit-a", "log_level": log_level}])
        data = {
            "Foo": "bar",
            "PRIORITY": LOG_SEVERITY_MAPPING[log_level],
            "SYSTEMD_UNIT": "unit-a",
        }
        assert ll.filter_by_level(data) == data

    def test_higher_level(self) -> None:
        log_level = "WARNING"
        ll = UnitLogLevel("test", [{"service_glob": "unit-a", "log_level": log_level}])
        data = {
            "Foo": "bar",
            "PRIORITY": LOG_SEVERITY_MAPPING[log_level] + 1,
            "SYSTEMD_UNIT": "unit-a",
        }
        assert not ll.filter_by_level(data)

    def test_lower_level(self) -> None:
        log_level = "WARNING"
        ll = UnitLogLevel("test", [{"service_glob": "unit-a", "log_level": log_level}])
        data = {
            "Foo": "bar",
            "PRIORITY": LOG_SEVERITY_MAPPING[log_level] - 1,
            "SYSTEMD_UNIT": "unit-a",
        }
        assert ll.filter_by_level(data) == data

    def test_no_systemd_unit(self) -> None:
        ll = UnitLogLevel("test", [{"service_glob": "unit-a", "log_level": "CRITICAL"}])
        data = {"Foo": "bar", "PRIORITY": LOG_SEVERITY_MAPPING["INFO"] - 1}
        # Since we do not have a systemd unit in the log entry, data should appear even though priority is too low
        assert ll.filter_by_level(data) == data

    def test_no_priority(self) -> None:
        log_level = "WARNING"
        ll = UnitLogLevel("test", [{"service_glob": "unit-a", "log_level": log_level}])
        data = {"Foo": "bar", "SYSTEMD_UNIT": "unit-a"}
        # data does not contain PRIORITY field so it should not be filtered
        assert ll.filter_by_level(data) == data

    def test_no_priority_or_unit(self) -> None:
        log_level = "WARNING"
        ll = UnitLogLevel("test", [{"service_glob": "unit-a", "log_level": log_level}])
        data = {"Foo": "bar"}
        # Both priority and unit are missing so no filtering should be done here either
        assert ll.filter_by_level(data) == data

    def test_unit_glob_matching(self) -> None:
        log_level = "WARNING"
        ll = UnitLogLevel("test", [{"service_glob": "unit-a*", "log_level": log_level}])
        data = {
            "Foo": "bar",
            "PRIORITY": LOG_SEVERITY_MAPPING[log_level],
            "SYSTEMD_UNIT": "unit-a-something",
        }
        assert ll.filter_by_level(data) == data
        data2 = {
            "Foo": "bar",
            "PRIORITY": LOG_SEVERITY_MAPPING["INFO"],
            "SYSTEMD_UNIT": "unit-a-something-else",
        }
        assert not ll.filter_by_level(data2)
        data3 = {
            "Foo": "bar",
            "PRIORITY": LOG_SEVERITY_MAPPING["WARNING"],
            "SYSTEMD_UNIT": "unita",
        }
        assert ll.filter_by_level(data3) == data3


class TestJournalObjectHandler(TestCase):
    def setUp(self) -> None:
        self.filter_a = FieldFilter("filter_a", {"fields": ["a"]})
        self.filter_b = FieldFilter("filter_b", {"fields": ["a", "b"]})
        self.sender_a = mock.Mock()
        self.sender_a.field_filter = self.filter_a
        self.sender_a.unit_log_levels = None
        self.sender_a.extra_field_values = {}
        self.sender_a.msg_buffer = MsgBuffer()
        self.sender_b = mock.Mock()
        self.sender_b.field_filter = self.filter_b
        self.sender_b.unit_log_levels = None
        self.sender_b.extra_field_values = {}
        self.sender_b.msg_buffer = MsgBuffer()
        self.sender_c = mock.Mock()
        self.sender_c.field_filter = None
        self.sender_c.unit_log_levels = None
        self.sender_c.extra_field_values = {}
        self.sender_c.msg_buffer = MsgBuffer()
        self.sender_d = mock.Mock()
        self.sender_d.field_filter = None
        self.priority_d = "INFO"
        self.unit_log_levels_d = UnitLogLevel(
            "unit_log_levels_d",
            [{"service_glob": "test-unit", "log_level": self.priority_d}],
        )
        self.sender_d.unit_log_levels = self.unit_log_levels_d
        self.sender_d.extra_field_values = {}
        self.sender_d.msg_buffer = MsgBuffer()
        self.pump = mock.Mock()
        self.reader = mock.Mock()
        self.reader.secret_filters = []
        self.reader.senders = {
            "sender_a": self.sender_a,
            "sender_b": self.sender_b,
            "sender_c": self.sender_c,
            "sender_d": self.sender_d,
        }

    def test_filtered_processing(self) -> None:
        jobject = JournalObject(entry=OrderedDict(a=1, b=2, c=3, REALTIME_TIMESTAMP=1), cursor="10")
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert ({"a": 1}, "10") in sender_a_msgs
        sender_b_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_b.msg_buffer.messages]
        assert ({"a": 1, "b": 2}, "10") in sender_b_msgs

        largest_data = json.dumps(
            OrderedDict(
                a=1,
                b=2,
                c=3,
                REALTIME_TIMESTAMP=1,
                timestamp=datetime.fromtimestamp(1, UTC).replace(tzinfo=None),
            ),
            default=default_json_serialization,
        ).encode("utf-8")
        assert len(self.sender_c.msg_buffer.messages) == 1
        self.reader.inc_line_stats.assert_called_once_with(journal_bytes=len(largest_data), journal_lines=1)

    def test_extra_field_values_stay_with_their_sender(self) -> None:
        self.sender_b.extra_field_values = {"b": "from_b"}
        self.sender_c.extra_field_values = {"origin": "c"}
        self.sender_d.unit_log_levels = None
        self.sender_d.extra_field_values = {"origin": "d", "only_d": True}
        sender_e = mock.Mock(field_filter=None, unit_log_levels=None, extra_field_values={}, msg_buffer=MsgBuffer())
        self.reader.senders["sender_e"] = sender_e
        jobject = JournalObject(entry=OrderedDict(a=1, b=2, REALTIME_TIMESTAMP=1), cursor="10")

        JournalObjectHandler(jobject, self.reader, self.pump).process()

        common = {"a": 1, "REALTIME_TIMESTAMP": 1, "timestamp": "1970-01-01T00:00:01"}
        sent = {
            name: [json.loads(msg) for msg, _ in sender.msg_buffer.messages] for name, sender in self.reader.senders.items()
        }
        assert sent == {
            "sender_a": [{"a": 1}],
            "sender_b": [{"a": 1, "b": "from_b"}],
            "sender_c": [{**common, "b": 2, "origin": "c"}],
            "sender_d": [{**common, "b": 2, "origin": "d", "only_d": True}],
            "sender_e": [{**common, "b": 2}],
        }

    def test_too_large_data(self) -> None:
        self.pump.make_tags.return_value = "tags"
        too_large = OrderedDict(a=1, b="x" * MAX_KAFKA_MESSAGE_SIZE)
        jobject = JournalObject(entry=too_large, cursor="10")
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        assert handler.process()[0] is True
        sender_a_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_a.msg_buffer.messages]
        assert ({"a": 1}, "10") in sender_a_msgs
        assert "too large message" in str(self.sender_b.msg_buffer.messages)

        self.pump.stats.increase.assert_called_once_with("journal.read_error", tags="tags")

    def test_truncate_long_message_preserves_timestamp(self) -> None:
        """Truncated messages must include the original 'timestamp' field so senders do not crash."""
        self.pump.make_tags.return_value = "tags"
        too_large = OrderedDict(
            MESSAGE="x" * MAX_KAFKA_MESSAGE_SIZE,
            REALTIME_TIMESTAMP=1_000_000,
        )
        jobject = JournalObject(entry=too_large, cursor="10")
        handler = JournalObjectHandler(jobject, self.reader, self.pump)
        handler.process()

        # sender_c has no field filter, so it receives the (possibly truncated) full entry
        assert len(self.sender_c.msg_buffer.messages) == 1
        raw, _ = self.sender_c.msg_buffer.messages[0]
        parsed = json.loads(raw.decode("utf-8"))

        assert "timestamp" in parsed, "truncated message must contain 'timestamp' for downstream senders"
        assert "error" in parsed, "truncated message must contain the 'error' field"
        assert "partial_data" in parsed, "truncated message must contain 'partial_data'"

    def test_log_level_filtering(self) -> None:
        expected_results = 0
        for priority in LOG_SEVERITY_MAPPING.values():
            if priority <= LOG_SEVERITY_MAPPING[self.priority_d]:
                expected_results += 1
            jobject = JournalObject(
                entry=OrderedDict(SYSTEMD_UNIT="test-unit", PRIORITY=priority),
                cursor="10",
            )
            handler = JournalObjectHandler(jobject, self.reader, self.pump)
            assert handler.process()[0] is True
        sender_d_msgs = [(json.loads(msg.decode("utf-8")), cursor) for msg, cursor in self.sender_d.msg_buffer.messages]
        assert len(sender_d_msgs) == expected_results


def test_journalpump_resume_cursor(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    statefile_path = tmp_path / "journalpump_state.json"
    sender_cursor = make_cursor(i=2)

    config = {
        "json_state_file_path": str(statefile_path),
        "readers": {
            "without_senders": {"senders": {}},
            "with_sender": {
                "senders": {
                    "fake_syslog": {
                        "output_type": "rsyslog",
                        "rsyslog_server": "127.0.0.1",
                        "rsyslog_port": 514,
                    },
                }
            },
        },
    }

    state = {
        "readers": {
            "without_senders": {
                "cursor": "reader_cursor",
            },
            "with_sender": {
                "cursor": "reader_cursor",
                "senders": {"fake_syslog": {"sent": {"cursor": sender_cursor}}},
            },
        },
        "start_time": datetime.now(UTC).replace(tzinfo=None).isoformat(),
    }

    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))

    with open(statefile_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(state))

    pump = JournalPump(journalpump_path)

    # Check that readers are initialized with the right cursors
    assert pump.readers["without_senders"].cursor == "reader_cursor"
    assert pump.readers["with_sender"].cursor == sender_cursor


def _pump_with_saved_sender_cursor(tmp_path: Path, cursor: str) -> JournalPump:
    statefile_path = tmp_path / "journalpump_state.json"
    config = {
        "json_state_file_path": str(statefile_path),
        "readers": {
            "a": {
                "senders": {
                    "fake_syslog": {"output_type": "rsyslog", "rsyslog_server": "127.0.0.1", "rsyslog_port": 514},
                },
            },
        },
    }
    state = {
        "readers": {"a": {"cursor": cursor, "senders": {"fake_syslog": {"sent": {"cursor": cursor}}}}},
        "start_time": datetime.now(UTC).replace(tzinfo=None).isoformat(),
    }
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    statefile_path.write_text(json.dumps(state), encoding="utf-8")
    return JournalPump(journalpump_path)


def test_reload_keeps_readers_when_only_other_config_changes(tmp_path: Path) -> None:
    config = {"readers": {"a": {"searches": [{"name": "untagged", "fields": {"MESSAGE": "x"}}], "senders": {}}}}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    reader = pump.readers["a"]

    state_path = str(tmp_path / "state.json")
    journalpump_path.write_text(json.dumps({**config, "json_state_file_path": state_path}), encoding="utf-8")
    pump.reload_config()

    assert pump.config["json_state_file_path"] == state_path
    assert pump.readers["a"] is reader


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        pytest.param(
            "unit_log_levels", {"host": [{"service_glob": "a.service", "log_level": "ERROR"}]}, id="unit-log-levels"
        ),
        pytest.param("field_filters", {"message_only": {"fields": ["MESSAGE"]}}, id="field-filters"),
        pytest.param("tags", {"env": "test"}, id="tags"),
        pytest.param("statsd", {"host": "127.0.0.1", "port": 8125}, id="statsd"),
        pytest.param("msg_buffer_max_length", 10, id="msg-buffer-max-length"),
        pytest.param("msg_buffer_max_bytes", 1024, id="msg-buffer-max-bytes"),
    ],
)
def test_reload_rebuilds_readers_when_a_setting_they_use_changes(tmp_path: Path, setting: str, value: Any) -> None:
    config: dict[str, Any] = {"readers": {"a": {"senders": {}}}}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    reader = pump.readers["a"]

    journalpump_path.write_text(json.dumps({**config, setting: value}), encoding="utf-8")
    pump.reload_config()

    assert pump.readers["a"] is not reader


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        pytest.param("tags", {}, id="empty-tags"),
        pytest.param("field_filters", {}, id="empty-field-filters"),
        pytest.param("unit_log_levels", {}, id="empty-unit-log-levels"),
        pytest.param("statsd", {}, id="empty-statsd"),
        pytest.param("statsd", None, id="null-statsd"),
    ],
)
def test_reload_keeps_readers_when_a_setting_they_use_is_set_to_empty(tmp_path: Path, setting: str, value: Any) -> None:
    config: dict[str, Any] = {"readers": {"a": {"senders": {}}}}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    reader = pump.readers["a"]

    journalpump_path.write_text(json.dumps({**config, setting: value}), encoding="utf-8")
    pump.reload_config()

    assert pump.readers["a"] is reader


def test_reload_gives_unchanged_readers_the_reopened_geoip_database(tmp_path: Path, mocker: MockerFixture) -> None:
    mocker.patch("geoip2.database.Reader", side_effect=lambda path: mock.Mock(name=path))
    config: dict[str, Any] = {"readers": {"a": {"senders": {}}}, "geoip_database": str(tmp_path / "GeoLite2-City.mmdb")}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    reader = pump.readers["a"]
    old_geoip = reader.geoip

    config["json_state_file_path"] = str(tmp_path / "state.json")
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump.reload_config()

    assert pump.readers["a"] is reader
    assert reader.geoip is pump.geoip
    assert reader.geoip is not old_geoip


def test_reload_keeps_readers_when_the_geoip_database_moves(tmp_path: Path, mocker: MockerFixture) -> None:
    mocker.patch("geoip2.database.Reader", side_effect=lambda path: mock.Mock(name=path))
    config: dict[str, Any] = {"readers": {"a": {"senders": {}}}, "geoip_database": str(tmp_path / "old.mmdb")}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    reader = pump.readers["a"]
    old_geoip = reader.geoip

    config["geoip_database"] = str(tmp_path / "new.mmdb")
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump.reload_config()

    assert pump.readers["a"] is reader
    assert reader.geoip is pump.geoip
    assert reader.geoip is not old_geoip


def test_reload_drops_the_geoip_database_once_it_is_removed(tmp_path: Path, mocker: MockerFixture) -> None:
    geoip_reader = mocker.patch("geoip2.database.Reader")
    config: dict[str, Any] = {"readers": {"a": {"senders": {}}}, "geoip_database": str(tmp_path / "GeoLite2-City.mmdb")}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    assert pump.readers["a"].geoip is geoip_reader.return_value

    del config["geoip_database"]
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump.reload_config()

    assert pump.readers["a"].geoip is None


_SENDER_REFERENCES = [
    pytest.param("field_filter", "field_filters", {"fields": ["MESSAGE"]}, id="field-filter"),
    pytest.param(
        "unit_log_level", "unit_log_levels", [{"service_glob": "a.service", "log_level": "ERROR"}], id="unit-log-level"
    ),
]


@pytest.mark.parametrize(("sender_key", "setting", "entry"), _SENDER_REFERENCES)
def test_reload_keeps_readers_running_when_a_sender_refers_to_a_removed_entry(
    tmp_path: Path, sender_key: str, setting: str, entry: Any
) -> None:
    sender = {"output_type": "rsyslog", "rsyslog_server": "127.0.0.1", "rsyslog_port": 514, sender_key: "x"}
    config: dict[str, Any] = {"readers": {"a": {"senders": {"s": sender}}}, setting: {"x": entry}}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    reader = pump.readers["a"]

    del config[setting]
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    os.kill(os.getpid(), signal.SIGHUP)
    pump.reload_if_requested()

    assert pump.readers["a"] is reader
    assert reader not in pump.stale_readers


def test_rejected_reload_leaves_the_running_setup_alone(tmp_path: Path) -> None:
    sender = {"output_type": "rsyslog", "rsyslog_server": "127.0.0.1", "rsyslog_port": 514, "field_filter": "f"}
    config: dict[str, Any] = {
        "readers": {"a": {"senders": {"s": sender}}},
        "field_filters": {"f": {"fields": ["MESSAGE"]}},
        "statsd": {"host": "127.0.0.1", "port": 8125},
        "tags": {"env": "old"},
    }
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    stats, field_filters, reader = pump.stats, pump.field_filters, pump.readers["a"]

    del config["field_filters"]
    config["statsd"] = {"host": "127.0.0.2", "port": 8125}
    config["tags"] = {"env": "new"}
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    os.kill(os.getpid(), signal.SIGHUP)
    pump.reload_if_requested()

    assert pump.stats is stats
    assert pump.field_filters is field_filters
    assert pump.make_tags() == {"env": "old"}
    assert pump.readers["a"] is reader


@pytest.mark.parametrize(("sender_key", "setting", "entry"), _SENDER_REFERENCES)
def test_start_rejects_a_sender_that_refers_to_a_missing_entry(
    tmp_path: Path, sender_key: str, setting: str, entry: Any
) -> None:
    sender = {"output_type": "rsyslog", "rsyslog_server": "127.0.0.1", "rsyslog_port": 514, sender_key: "x"}
    config = {"readers": {"a": {"senders": {"s": sender}}}, setting: {"other": entry}}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")

    with pytest.raises(ValueError, match=f"Sender 's' of reader 'a' uses unknown {sender_key} 'x'"):
        JournalPump(journalpump_path)


def test_reload_gives_readers_the_new_unit_log_levels(tmp_path: Path) -> None:
    config: dict[str, Any] = {
        "readers": {"a": {"senders": {}}},
        "unit_log_levels": {"host": [{"service_glob": "journalpump.service", "log_level": "NOTICE"}]},
    }
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)

    config["unit_log_levels"]["host"].append({"service_glob": "a.service", "log_level": "ERROR"})
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump.reload_config()

    unit_log_levels = pump.readers["a"].unit_log_levels
    assert unit_log_levels is not None
    assert unit_log_levels["host"].levels == (("journalpump.service", "NOTICE"), ("a.service", "ERROR"))


def _force_readers_reload(pump: JournalPump) -> None:
    # Readers are only rebuilt when their config changes
    config = {**pump.config, "readers": {**pump.config["readers"], "reload_trigger": {"senders": {}}}}
    pump.config_path.write_text(json.dumps(config), encoding="utf-8")
    pump.reload_config()


def test_reload_resumes_from_in_memory_position(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    # Last periodic save, taken before the most recent delivery
    saved_cursor, live_cursor, in_flight_cursor = make_cursor(i=1), make_cursor(i=2), make_cursor(i=3)
    pump = _pump_with_saved_sender_cursor(tmp_path, saved_cursor)
    try:
        reader = pump.readers["a"]
        reader.initialize_senders()
        reader.cursor = live_cursor
        sender = reader.senders["fake_syslog"]
        sender.mark_sent(messages=[b"x"], cursor=live_cursor)

        # A batch still in flight when the reload starts completes while senders are joined
        real_join = sender.join

        def join_after_inflight_batch(timeout: float | None = None) -> None:
            sender.mark_sent(messages=[b"y"], cursor=in_flight_cursor)
            real_join(timeout)

        sender.join = join_after_inflight_batch  # type: ignore[method-assign]

        # The real thread may exit right after request_stop(), which would skip the patched join
        with caplog.at_level(logging.INFO), mock.patch.object(sender, "is_alive", return_value=True):
            _force_readers_reload(pump)

        # Snapshot must be taken after the join, so the in-flight batch is not redelivered
        assert pump.readers["a"].cursor == in_flight_cursor
        assert "sender 'fake_syslog' sent cursor from live state" in caplog.text
    finally:
        pump.cleanup()


def test_reload_sender_without_confirmed_delivery_does_not_rewind(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    cursor = make_cursor(i=1)
    pump = _pump_with_saved_sender_cursor(tmp_path, cursor)
    try:
        assert pump.readers["a"].cursor == cursor
        # Sender is up but has not delivered anything yet
        pump.readers["a"].initialize_senders()

        with caplog.at_level(logging.INFO):
            _force_readers_reload(pump)

        # None would mean starting over from the head of the journal
        assert pump.readers["a"].cursor == cursor
        assert "full sync" not in caplog.text
        assert "(sender 'fake_syslog' sent cursor from live state)" in caplog.text
    finally:
        pump.cleanup()


def _pump_with_sender_cursors(tmp_path: Path, saved: Mapping[str, str | None], configured: list[str]) -> JournalPump:
    statefile_path = tmp_path / "journalpump_state.json"
    config = {
        "json_state_file_path": str(statefile_path),
        "readers": {
            "a": {
                "senders": {
                    name: {"output_type": "rsyslog", "rsyslog_server": "127.0.0.1", "rsyslog_port": 514}
                    for name in configured
                }
            }
        },
    }
    state = {
        "readers": {"a": {"cursor": "reader_cursor", "senders": {n: {"sent": {"cursor": c}} for n, c in saved.items()}}},
        "start_time": datetime.now(UTC).replace(tzinfo=None).isoformat(),
    }
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    statefile_path.write_text(json.dumps(state), encoding="utf-8")
    return JournalPump(journalpump_path)


@pytest.mark.parametrize("slow_name,fast_name", [("a_slow", "z_fast"), ("z_slow", "a_fast")])
def test_configure_readers_resumes_from_oldest_sender_cursor(tmp_path: Path, slow_name: str, fast_name: str) -> None:
    slow, fast = make_cursor(i=1), make_cursor(i=2)

    pump = _pump_with_sender_cursors(tmp_path, {slow_name: slow, fast_name: fast}, [slow_name, fast_name])

    try:
        assert pump.readers["a"].cursor == slow
    finally:
        pump.cleanup()


@pytest.mark.parametrize("none_name", ["a_none", "z_none"])
def test_configure_readers_none_cursor_means_full_sync(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, none_name: str
) -> None:
    saved = {none_name: None, "m_ok": make_cursor(i=2)}

    with caplog.at_level(logging.INFO):
        pump = _pump_with_sender_cursors(tmp_path, saved, [none_name, "m_ok"])

    try:
        assert pump.readers["a"].cursor is None
        assert f"Sender '{none_name}' for reader 'a' needs full sync from initial position" in caplog.text
        assert (
            f"Reader 'a' resuming from cursor position: None "
            f"(full sync, sender '{none_name}' has no confirmed delivery (state file))"
        ) in caplog.text
    finally:
        pump.cleanup()


def test_configure_readers_ignores_senders_missing_from_config(tmp_path: Path) -> None:
    saved = {"removed": make_cursor(i=1), "kept": make_cursor(i=5)}

    pump = _pump_with_sender_cursors(tmp_path, saved, ["kept"])

    try:
        assert pump.readers["a"].cursor == saved["kept"]
    finally:
        pump.cleanup()


@pytest.mark.parametrize(
    "saved",
    [
        {"a_valid": make_cursor(i=1), "z_opaque": "opaque"},
        {"z_valid": make_cursor(i=1), "a_opaque": "opaque"},
        {"only_opaque": "opaque"},
    ],
)
def test_configure_readers_unparseable_cursor_uses_initial_position(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, saved: dict[str, str]
) -> None:
    with caplog.at_level(logging.INFO):
        pump = _pump_with_sender_cursors(tmp_path, saved, list(saved))

    try:
        assert pump.readers["a"].cursor is None
        assert "for reader 'a' has unparseable cursor 'opaque', needs full sync from initial position" in caplog.text
        assert "has unparseable cursor (state file)" in caplog.text
    finally:
        pump.cleanup()


def test_reload_disconnected_sender_behind_holds_reader_back(tmp_path: Path) -> None:
    saved_cursor, slow_cursor, fast_cursor = make_cursor(i=1), make_cursor(i=3), make_cursor(i=7)
    pump = _pump_with_sender_cursors(tmp_path, {"a_slow": saved_cursor, "z_fast": saved_cursor}, ["a_slow", "z_fast"])

    try:
        reader = pump.readers["a"]
        reader.initialize_senders()
        reader.senders["a_slow"].mark_sent(messages=[b"x"], cursor=slow_cursor)
        reader.senders["z_fast"].mark_sent(messages=[b"x"], cursor=fast_cursor)
        reader.senders["a_slow"].mark_disconnected("down")

        with mock.patch.object(reader.senders["a_slow"], "is_alive", return_value=False):
            _force_readers_reload(pump)

        assert pump.readers["a"].cursor == slow_cursor
    finally:
        pump.cleanup()


def test_reload_failed_init_sender_does_not_change_resume_cursor(tmp_path: Path, mocker: MockerFixture) -> None:
    class FlakyRsyslogSender(RsyslogSender):
        def __init__(self, *, name: str, **kwargs: Any) -> None:
            if name == "flaky":
                raise SenderInitializationError
            super().__init__(name=name, **kwargs)

    mocker.patch.dict(senders.output_type_to_sender_class, {"rsyslog": FlakyRsyslogSender})
    saved_cursor, sent_cursor = make_cursor(i=2), make_cursor(i=7)
    pump = _pump_with_sender_cursors(tmp_path, {"healthy": saved_cursor}, ["flaky", "healthy"])

    try:
        reader = pump.readers["a"]
        reader.initialize_senders()
        reader.senders["healthy"].mark_sent(messages=[b"x"], cursor=sent_cursor)

        _force_readers_reload(pump)

        assert set(reader.senders) == {"healthy"}
        assert pump.readers["a"].cursor == sent_cursor
    finally:
        pump.cleanup()


def _recording_sender(events: list[tuple[str, str]], name: str) -> mock.Mock:
    sender = mock.Mock()
    sender.is_alive.return_value = True
    sender.request_stop.side_effect = lambda: events.append(("stop", name))
    sender.join.side_effect = lambda timeout=None: events.append(("join", name))
    sender.get_state.return_value = {"sent": {"cursor": f"{name}_cursor"}}
    return sender


def test_reload_stops_all_senders_before_joining_any(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps({"readers": {"a": {"senders": {}}, "b": {"senders": {}}}}), encoding="utf-8")

    pump = JournalPump(journalpump_path)
    try:
        events: list[tuple[str, str]] = []
        pump.readers["a"].senders = {"s": _recording_sender(events, "a")}
        pump.readers["b"].senders = {"s": _recording_sender(events, "b")}

        _force_readers_reload(pump)

        # Stopping and joining one reader at a time would serialize their shutdowns
        assert events == [("stop", "a"), ("stop", "b"), ("join", "a"), ("join", "b")]
    finally:
        pump.cleanup()


def test_shutdown_saves_state_after_joining_senders(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    statefile_path = tmp_path / "journalpump_state.json"
    journalpump_path.write_text(
        json.dumps({"json_state_file_path": str(statefile_path), "readers": {"a": {"senders": {}}}}), encoding="utf-8"
    )

    pump = JournalPump(journalpump_path)
    events: list[tuple[str, str]] = []
    sender = _recording_sender(events, "a")
    sender.get_state.return_value = {"sent": {"cursor": "before_join"}}

    def finish_inflight_batch(timeout: float | None = None) -> None:
        events.append(("join", "a"))
        sender.get_state.return_value = {"sent": {"cursor": "in_flight"}}

    sender.join.side_effect = finish_inflight_batch
    pump.readers["a"].senders = {"s": sender}

    pump.cleanup()

    assert events == [("stop", "a"), ("join", "a")]
    # A batch delivered while senders are joined must be in the saved state, or it is redelivered on restart
    with open(statefile_path, encoding="utf-8") as fp:
        assert json.load(fp)["readers"]["a"]["senders"]["s"]["sent"]["cursor"] == "in_flight"


def test_stop_readers_shares_one_join_deadline(tmp_path: Path, mocker: MockerFixture) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps({"readers": {"a": {"senders": {}}, "b": {"senders": {}}}}), encoding="utf-8")

    pump = JournalPump(journalpump_path)
    try:
        now = [100.0]
        mocker.patch("journalpump.journalpump.time").monotonic.side_effect = lambda: now[0]
        timeouts: list[float] = []

        def hang_until_timeout(timeout: float) -> None:
            timeouts.append(timeout)
            now[0] += timeout

        for reader in pump.readers.values():
            sender = mock.Mock()
            sender.is_alive.return_value = True
            sender.join.side_effect = hang_until_timeout
            reader.senders = {"s": sender}

        pump.stop_readers(timeout=30.0)

        # A hung sender in the first reader must not give the next reader a fresh budget
        assert timeouts == [30.0, 0.0]
    finally:
        pump.cleanup()


def test_join_senders_skips_dead_senders() -> None:
    reader = JournalReader(name="foo", config={}, field_filters={}, geoip=None, stats=mock.Mock(), searches=[])
    dead, alive = mock.Mock(), mock.Mock()
    dead.is_alive.return_value = False
    alive.is_alive.return_value = True
    reader.senders = {"dead": dead, "alive": alive}

    reader.join_senders(deadline=time.monotonic() + 5.0)

    dead.join.assert_not_called()
    alive.join.assert_called_once()
    assert 0.0 < alive.join.call_args.kwargs["timeout"] <= 5.0


def test_journalpump_sighup_applies_new_readers(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"

    with open(journalpump_path, "w", encoding="utf-8") as fp:
        json.dump({"readers": {"before_reload": {"senders": {}}}}, fp)

    pump = JournalPump(journalpump_path)
    assert set(pump.readers) == {"before_reload"}

    with open(journalpump_path, "w", encoding="utf-8") as fp:
        json.dump({"readers": {"after_reload": {"senders": {}}}}, fp)

    os.kill(os.getpid(), signal.SIGHUP)

    assert set(pump.readers) == {"before_reload"}
    pump.reload_if_requested()
    assert set(pump.readers) == {"after_reload"}


def test_reload_if_requested_survives_broken_config(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    with open(journalpump_path, "w", encoding="utf-8") as fp:
        json.dump({"readers": {"r": {"senders": {}}}}, fp)

    pump = JournalPump(journalpump_path)
    journalpump_path.write_text("{", encoding="utf-8")
    os.kill(os.getpid(), signal.SIGHUP)
    pump.reload_if_requested()
    assert set(pump.readers) == {"r"}


def test_failed_reload_is_retried_on_the_next_sighup(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps({"readers": {"before_reload": {"senders": {}}}}), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    journalpump_path.write_text(json.dumps({"readers": {"after_reload": {"senders": {}}}}), encoding="utf-8")

    with mock.patch.object(pump, "configure_readers", side_effect=OSError("transient failure")):
        os.kill(os.getpid(), signal.SIGHUP)
        pump.reload_if_requested()
    assert set(pump.readers) == {"before_reload"}

    # The config file has not changed since the failed attempt, and the retry must still apply it.
    os.kill(os.getpid(), signal.SIGHUP)
    pump.reload_if_requested()
    assert set(pump.readers) == {"after_reload"}


def test_failed_reload_tells_systemd_the_reload_is_over(tmp_path: Path, mocker: MockerFixture) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps({"readers": {"r": {"senders": {}}}}), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    journalpump_path.write_text("{", encoding="utf-8")
    notify = mocker.patch("journalpump.daemon.daemon.notify")

    os.kill(os.getpid(), signal.SIGHUP)
    pump.reload_if_requested()

    assert notify.call_args_list == [
        mock.call("RELOADING=1"),
        mock.call("READY=1\nSTATUS=Reloading configuration failed, see the logs"),
    ]


def test_successful_reload_clears_the_failure_status(tmp_path: Path, mocker: MockerFixture) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps({"readers": {"r": {"senders": {}}}}), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    journalpump_path.write_text(json.dumps({"readers": {"r2": {"senders": {}}}}), encoding="utf-8")
    notify = mocker.patch("journalpump.daemon.daemon.notify")

    os.kill(os.getpid(), signal.SIGHUP)
    pump.reload_if_requested()

    assert notify.call_args_list == [mock.call("RELOADING=1"), mock.call("READY=1\nSTATUS=")]


def test_applied_config_is_not_applied_again_for_an_unchanged_file(tmp_path: Path, mocker: MockerFixture) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps({"readers": {"r": {"senders": {}}}}), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    handle_new_config = mocker.patch.object(pump, "handle_new_config")

    os.kill(os.getpid(), signal.SIGHUP)
    pump.reload_if_requested()

    handle_new_config.assert_not_called()


def test_journalpump_sigterm_at_end_of_iteration(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"

    with open(journalpump_path, "w", encoding="utf-8") as fp:
        json.dump({"readers": {"reader": {"senders": {}}}}, fp)

    pump = JournalPump(journalpump_path)

    registered_fds: list[int] = []

    def stop_at_end_of_iteration() -> None:
        registered_fds.extend(pump.reader_by_fd)
        signal.raise_signal(signal.SIGTERM)

    # The last statement of the loop body, so the signal lands after the
    # iteration purged its stale fds and after the reader was registered.
    with (
        mock.patch.object(pump, "ping_watchdog", side_effect=stop_at_end_of_iteration),
        mock.patch.object(PumpReader, "has_persistent_files", return_value=True),
    ):
        pump.run()

    assert registered_fds, "reader never made it into the poller, so teardown was not exercised"
    assert not pump.stale_readers


def test_journalpump_state_file(tmp_path: Path) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    statefile_path = tmp_path / "journalpump_state.json"
    config = {
        "json_state_file_path": str(statefile_path),
        "readers": {
            "state_test": {
                "senders": {
                    "fake_syslog": {
                        "output_type": "rsyslog",
                        "rsyslog_server": "127.0.0.1",
                        "rsyslog_port": 514,
                    },
                },
            },
        },
    }

    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))

    pump = JournalPump(journalpump_path)
    for reader in pump.readers.values():
        reader.initialize_senders()
        sleep(1.1)
        reader.request_stop()
    pump.save_state()

    with open(statefile_path, "r", encoding="utf-8") as fp:
        state = json.load(fp)

    assert "readers" in state
    assert "start_time" in state
    assert "state_test" in state["readers"]
    reader_state = state["readers"]["state_test"]
    assert reader_state.get("total_bytes") == 0
    assert reader_state.get("total_lines") == 0
    assert "senders" in reader_state
    assert "fake_syslog" in reader_state["senders"]
    sender_state = reader_state["senders"]["fake_syslog"]
    assert "health" in sender_state
    assert "elapsed" in sender_state["health"]
    assert sender_state["health"]["elapsed"] > 1.0
    assert "status" in sender_state["health"]
    assert sender_state["health"]["status"] == "stopped"


@responses.activate
def test_es_sender() -> None:
    url = "http://localhost:1234"
    responses.add(
        responses.Response(
            method=responses.GET,
            url=f"{url}",
            json={
                "name": "eeee",
                "cluster_name": "im_cluster",
                "version": {"number": "7.10.2"},
            },
        ),
    )
    responses.add(
        responses.Response(
            method=responses.GET,
            url=f"{url}/_aliases",
            json={},
        ),
    )
    responses.add(
        responses.Response(
            method=responses.POST,
            url=f"{url}/journalpump-2019-10-07/_bulk",
        ),
    )
    es = ElasticsearchSender(
        name="es",
        reader=mock.Mock(),
        stats=mock.Mock(),
        field_filter=None,
        config={"elasticsearch_url": url},
    )
    assert es.send_messages(messages=[b'{"timestamp": "2019-10-07 14:00:00"}'], cursor=None)


@responses.activate
def test_os_sender() -> None:
    url = "http://localhost:1234"
    responses.add(
        responses.Response(
            method=responses.GET,
            url=f"{url}",
            json={
                "name": "oooo",
                "cluster_name": "im_cluster",
                "version": {"number": "1.2.4"},
            },
        ),
    )
    responses.add(
        responses.Response(
            method=responses.GET,
            url=f"{url}/_aliases",
            json={},
        ),
    )
    responses.add(
        responses.Response(
            method=responses.POST,
            url=f"{url}/journalpump-2019-10-07/_bulk",
        ),
    )
    opensearch_sender = OpenSearchSender(
        name="os",
        reader=mock.Mock(),
        stats=mock.Mock(),
        field_filter=None,
        config={"opensearch_url": url},
    )
    assert opensearch_sender.send_messages(messages=[b'{"timestamp": "2019-10-07 14:00:00"}'], cursor=None)


@mock.patch("time.time", return_value=1590581737.308352 + 60)
def test_awscloudwatch_sender(_mock_time: mock.Mock) -> None:
    botocore_session = botocore.session.get_session()
    logs = botocore_session.create_client("logs", region_name="us-east-1")
    sender = AWSCloudWatchSender(
        name="awscloudwatch",
        reader=mock.Mock(),
        stats=mock.Mock(),
        field_filter=None,
        config={
            "aws_cloudwatch_log_group": "group",
            "aws_cloudwatch_log_stream": "stream",
        },
        aws_cloudwatch_logs=logs,
    )

    with Stubber(logs) as stubber:
        stubber.add_client_error("create_log_group", service_error_code="ResourceAlreadyExistsException")
        stubber.add_response("create_log_stream", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response(
            "describe_log_streams",
            {"logStreams": [{"logStreamName": "stream", "uploadSequenceToken": "token"}]},
            {"logGroupName": "group"},
        )
        sender._init_log_group()
        assert sender._next_sequence_token == "token"  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()

    with Stubber(logs) as stubber:
        stubber.add_response(
            "put_log_events",
            {
                "ResponseMetadata": {"HTTPStatusCode": 200},
                "nextSequenceToken": "token1",
                "rejectedLogEventsInfo": {},
            },
        )
        sender.send_messages(messages=[b'{"REALTIME_TIMESTAMP": 1590581737.308352}'], cursor=None)
        assert sender._next_sequence_token == "token1"  # pylint: disable=protected-access
        assert sender._sent_count == 1  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()

    with Stubber(logs) as stubber:
        expected_args = {
            "logGroupName": "group",
            "logStreamName": "stream",
            "logEvents": [{"timestamp": 123456789000, "message": '{"MESSAGE": "Hello World!"}'}],
            "sequenceToken": "token1",
        }
        stubber.add_response(
            "put_log_events",
            {
                "ResponseMetadata": {"HTTPStatusCode": 200},
                "nextSequenceToken": "token2",
                "rejectedLogEventsInfo": {},
            },
            expected_args,
        )
        with mock.patch("time.time", return_value=123456789):
            sender.send_messages(messages=[b'{"MESSAGE": "Hello World!"}'], cursor=None)
        assert sender._next_sequence_token == "token2"  # pylint: disable=protected-access
        assert sender._sent_count == 2  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()

    with Stubber(logs) as stubber:
        expected_args = {
            "logGroupName": "group",
            "logStreamName": "stream",
            "logEvents": [
                {
                    "timestamp": 1590581737308,
                    "message": '{"REALTIME_TIMESTAMP": 1590581737.308352}',
                }
            ],
            "sequenceToken": "token2",
        }
        stubber.add_response(
            "put_log_events",
            {
                "ResponseMetadata": {"HTTPStatusCode": 200},
                "nextSequenceToken": "token2",
                "rejectedLogEventsInfo": {},
            },
            expected_args,
        )
        sender.send_messages(messages=[b'{"REALTIME_TIMESTAMP": 1590581737.308352}'], cursor=None)
        assert sender._next_sequence_token == "token2"  # pylint: disable=protected-access
        assert sender._sent_count == 3  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()

    with Stubber(logs) as stubber:
        stubber.add_client_error("put_log_events", service_error_code="ThrottlingException")
        stubber.add_response("create_log_group", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response("create_log_stream", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response(
            "describe_log_streams",
            {"logStreams": [{"logStreamName": "stream", "uploadSequenceToken": "token"}]},
            {"logGroupName": "group"},
        )
        sender.send_messages(messages=[b'{"REALTIME_TIMESTAMP": 1590581737.308352}'], cursor=None)
        assert sender._connected  # pylint: disable=protected-access
        assert sender._sent_count == 3  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()

    with Stubber(logs) as stubber:
        stubber.add_client_error("put_log_events", service_error_code="InternalFailure")
        stubber.add_response("create_log_group", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response("create_log_stream", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response(
            "describe_log_streams",
            {"logStreams": [{"logStreamName": "stream", "uploadSequenceToken": "token"}]},
            {"logGroupName": "group"},
        )
        sender.send_messages(messages=[b'{"REALTIME_TIMESTAMP": 1590581737.308352}'], cursor=None)
        assert sender._connected  # pylint: disable=protected-access
        assert sender._sent_count == 3  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()


@mock.patch("time.time", return_value=1590581737.308352 + 60)
def test_awscloudwatch_sender_init(_mock_time: mock.Mock) -> None:
    botocore_session = botocore.session.get_session()
    logs = botocore_session.create_client("logs", region_name="us-east-1")
    sender = AWSCloudWatchSender(
        name="awscloudwatch",
        reader=mock.Mock(),
        stats=mock.Mock(),
        field_filter=None,
        config={
            "aws_cloudwatch_log_group": "group",
            "aws_cloudwatch_log_stream": "stream",
        },
        aws_cloudwatch_logs=logs,
    )

    # Test that _init_log_group raises SenderInitializationError after
    # aws_cloudwatch.MAX_INIT_TRIES attempts, and that send_messages keeps the batch instead of raising
    with Stubber(logs) as stubber:
        for _ in range(MAX_INIT_TRIES * 2):
            stubber.add_client_error(
                "create_log_group",
                service_error_code="AccessDeniedException",
                http_status_code=400,
            )

        with pytest.raises(SenderInitializationError):
            sender._init_log_group()  # pylint: disable=protected-access
        assert not sender.send_messages(messages=[b'{"REALTIME_TIMESTAMP": 1590581737.308352}'], cursor=None)
        stubber.assert_no_pending_responses()

    # Test that AWSCloudWatchSender initializes correctly when init is retried
    # after an AccessDeniedException
    with Stubber(logs) as stubber:
        stubber.add_client_error(
            "create_log_group",
            service_error_code="AccessDeniedException",
            http_status_code=400,
        )
        stubber.add_response("create_log_group", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response("create_log_stream", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response(
            "describe_log_streams",
            {"logStreams": [{"logStreamName": "stream", "uploadSequenceToken": "token"}]},
            {"logGroupName": "group"},
        )
        stubber.add_response(
            "put_log_events",
            {
                "ResponseMetadata": {"HTTPStatusCode": 200},
                "nextSequenceToken": "token2",
                "rejectedLogEventsInfo": {},
            },
        )
        sender.mark_disconnected()
        sender.send_messages(messages=[b'{"REALTIME_TIMESTAMP": 1590581737.308352}'], cursor=None)
        # _connected is set to True after initialization is completed
        assert sender._connected  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()

    # Test that AWSCloudWatchSender initializes correctly when init is retried
    # after a ServiceUnavailable error
    with Stubber(logs) as stubber:
        stubber.add_client_error(
            "create_log_group",
            service_error_code="ServiceUnavailable",
            http_status_code=503,
        )
        stubber.add_response("create_log_group", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response("create_log_stream", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response(
            "describe_log_streams",
            {"logStreams": [{"logStreamName": "stream", "uploadSequenceToken": "token"}]},
            {"logGroupName": "group"},
        )
        stubber.add_response(
            "put_log_events",
            {
                "ResponseMetadata": {"HTTPStatusCode": 200},
                "nextSequenceToken": "token2",
                "rejectedLogEventsInfo": {},
            },
        )
        sender.mark_disconnected()
        sender.send_messages(messages=[b'{"REALTIME_TIMESTAMP": 1590581737.308352}'], cursor=None)
        # _connected is set to True after initialization is completed
        assert sender._connected  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()


# Exceptions from botocore.paginate need to be handled in AWSCloudWatch.__init__
def test_awscloudwatch_sender_init_paginate() -> None:
    botocore_session = botocore.session.get_session()
    logs = botocore_session.create_client("logs", region_name="us-east-1")
    sender = AWSCloudWatchSender(
        name="awscloudwatch",
        reader=mock.Mock(),
        stats=mock.Mock(),
        field_filter=None,
        config={
            "aws_cloudwatch_log_group": "group",
            "aws_cloudwatch_log_stream": "stream",
        },
        aws_cloudwatch_logs=logs,
    )

    # Test that AWSCloudWatchSender correctly handles immediately the AccessDeniedException embedded in a ClientError
    with Stubber(logs) as stubber:
        stubber.add_response("create_log_group", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        stubber.add_response("create_log_stream", {"ResponseMetadata": {"HTTPStatusCode": 200}})
        # Simulate the uncaught AccessDeniedException exception embedded in a ClientError
        with mock.patch.object(
            botocore.paginate.PageIterator,
            "__iter__",
            side_effect=botocore.exceptions.ClientError(
                {"Error": {"Code": "AccessDeniedException", "Message": "DUMMY"}}, "DescribeLogStreams"
            ),
        ):
            sender._init_log_group()
            # _connected is set to False as soon as the Error Code is "AccessDeniedException"
            assert not sender._connected  # pylint: disable=protected-access
        stubber.assert_no_pending_responses()


class WorkingSender:
    def __init__(self, **kwargs: object) -> None:  # pylint: disable=unused-argument
        self.msg_buffer = MsgBuffer()

    def start(self) -> None:
        pass

    def request_stop(self) -> None:
        pass


def test_single_sender_init_fail() -> None:
    """Test JournalReader initialize_senders() behavior in the case
    where a sender fails during init and others don't.
    """
    config = {
        "senders": {
            "bar": {
                "output_type": "aws_cloudwatch",
                "aws_cloudwatch_log_group": "group",
                "aws_cloudwatch_log_stream": "stream",
                "aws_region": "us-east-1",
                "aws_access_key_id": "key",
                "aws_secret_access_key": "incorrect",
            },
            "cafe": {"output_type": "file", "file_output": "/tmp/journalpump_test.log"},
        }
    }

    class FailingSender:
        def __init__(self, **kwargs: object) -> None:  # pylint: disable=unused-argument
            raise SenderInitializationError

    # One failing, one working sender
    senders.output_type_to_sender_class["aws_cloudwatch"] = FailingSender
    senders.output_type_to_sender_class["file"] = WorkingSender
    journal_reader = JournalReader(
        name="foo",
        config=config,
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    # initialize_senders() will eventually get called
    # during the operation and initializes the senders
    # We call it here directly
    journal_reader.initialize_senders()
    # Only file sender "cafe" should be in senders dict
    assert len(journal_reader.senders) == 1
    assert list(journal_reader.senders.keys()) == ["cafe"]
    assert journal_reader._initialized_senders == {"cafe"}  # pylint: disable=protected-access
    assert journal_reader.get_write_limit_bytes() == _5_MB
    assert journal_reader.get_write_limit_message_count() == 50000

    # New config creates new instance of JournalReader, so we can just create a new instance
    # Two working senders
    senders.output_type_to_sender_class["aws_cloudwatch"] = WorkingSender
    senders.output_type_to_sender_class["file"] = WorkingSender
    journal_reader = JournalReader(
        name="foo",
        config=config,
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    journal_reader.initialize_senders()
    # Now we should have both "bar" and "cafe"
    assert len(journal_reader.senders) == 2
    assert sorted(journal_reader.senders.keys()) == ["bar", "cafe"]
    assert journal_reader._initialized_senders == {  # pylint: disable=protected-access
        "bar",
        "cafe",
    }  # pylint: disable=protected-access
    assert journal_reader.get_write_limit_bytes() == _5_MB
    assert journal_reader.get_write_limit_message_count() == 50000


def test_sender_retried_after_init_failure_resumes_from_current_cursor(mocker: MockerFixture) -> None:
    sent_cursors: dict[str, str | None] = {}
    flaky_available = False

    class RecordingSender(WorkingSender):
        def __init__(self, *, name: str, sent_cursor: str | None, **kwargs: object) -> None:
            if name == "flaky" and not flaky_available:
                raise SenderInitializationError
            super().__init__(**kwargs)
            sent_cursors[name] = sent_cursor

    mocker.patch.dict(senders.output_type_to_sender_class, {"file": RecordingSender})
    journal_reader = JournalReader(
        name="foo",
        config={"senders": {"healthy": {"output_type": "file"}, "flaky": {"output_type": "file"}}},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
        seek_to="c1",
    )

    journal_reader.initialize_senders()
    assert sent_cursors == {"healthy": "c1"}

    # The healthy sender keeps the reader moving while the flaky one is down
    journal_reader.cursor = "c2"
    flaky_available = True
    journal_reader.initialize_senders()

    # Resuming from "c1" would redeliver everything the reader consumed in the meantime
    assert sent_cursors == {"healthy": "c1", "flaky": "c2"}
    assert journal_reader._failed_senders == 0  # pylint: disable=protected-access


@pytest.mark.parametrize(
    "has_persistent_files,has_runtime_files",
    ([True, True], [True, False], [False, False], [False, True]),
)
def test_journalpump_init_journal_files(tmp_path: Path, has_persistent_files: bool, has_runtime_files: bool) -> None:
    journalpump_path = tmp_path / "journalpump.json"
    config = {
        "field_filters": {"filter_a": {"fields": ["message"]}},
        "readers": {
            "foo": {
                "senders": {
                    "bar": {
                        "field_filter": "filter_a",
                        "logplex_token": "foo",
                        "logplex_log_input_url": "http://logplex.com",
                        "output_type": "logplex",
                    },
                },
            },
        },
    }

    with open(journalpump_path, "w", encoding="utf-8") as fp:
        fp.write(json.dumps(config))
    a = JournalPump(journalpump_path)

    assert len(a.field_filters) == 1
    assert len(a.readers) == 1
    for rn, r in a.readers.items():
        assert rn == "foo"

        with (
            mock.patch.object(PumpReader, "has_persistent_files", return_value=has_persistent_files),
            mock.patch.object(PumpReader, "has_runtime_files", return_value=has_runtime_files),
        ):
            r.create_journald_reader_if_missing()

        if not has_persistent_files and not has_runtime_files:
            assert not r.senders
            assert r.journald_reader is None
        else:
            assert len(r.senders) == 1
            assert r.journald_reader
            for sn, s in r.senders.items():
                assert sn == "bar"
                s.running = False
                s.join()

        r.running = False


def test_journalpump_sender_classes_importable() -> None:
    # Ensure get_sender_class works with all defined output types
    for output_type in senders.output_type_to_sender_class_path:
        assert senders.get_sender_class(output_type)


def test_journal_reader_with_single_broken_sender_should_return_0_as_limit() -> None:
    config = {
        "senders": {
            "bar": {
                "output_type": "failing_sender",
            },
        },
    }

    class FailingSender:
        def __init__(self, **kwargs: object) -> None:
            raise SenderInitializationError

    senders.output_type_to_sender_class["failing_sender"] = FailingSender

    journal_reader = JournalReader(
        name="foo",
        config=config,
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    journal_reader.update_status()

    assert journal_reader.get_write_limit_bytes() == 0
    assert journal_reader.get_write_limit_message_count() == 0


def test_journal_reader_without_senders_should_return_0_as_limit() -> None:
    config: dict[str, Any] = {
        "senders": {},
    }

    journal_reader = JournalReader(
        name="foo",
        config=config,
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        searches=[],
    )
    journal_reader.update_status()

    assert journal_reader.get_write_limit_bytes() == _5_MB
    assert journal_reader.get_write_limit_message_count() == CHUNK_SIZE


def test_broken_reader(mocker: MockerFixture, caplog: LogCaptureFixture) -> None:
    config = {
        "senders": {"cafe": {"output_type": "file", "file_output": "/tmp/journalpump_test.log"}},
    }

    journal_reader = JournalReader(
        name="foo",
        config=config,
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        initial_position="tail",
        searches=[],
    )

    mocker.patch.object(PumpReader, "__next__", side_effect=OSError("Bad message"))
    senders.output_type_to_sender_class["file"] = WorkingSender

    caplog.clear()
    journal_reader.create_journald_reader_if_missing()
    assert ["Corrupted log entry in foo"] == [r.message for r in caplog.records]


def test_tail_initialization_steps_past_last_entry(mocker: MockerFixture) -> None:
    # sd_journal_next() is not allowed immediately after sd_journal_seek_tail();
    # get_previous() must run first to land on the last entry, then read_next()
    # steps past it to the true tail.
    calls = []
    journal_reader = JournalReader(
        name="foo",
        config={"senders": {}},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        initial_position="tail",
        searches=[],
    )

    mocker.patch.object(PumpReader, "has_persistent_files", return_value=True)
    mocker.patch.object(PumpReader, "seek_tail", side_effect=lambda: calls.append("seek_tail"))
    mocker.patch.object(PumpReader, "get_previous", side_effect=lambda: calls.append("get_previous"))
    mocker.patch.object(JournalReader, "read_next", side_effect=lambda: calls.append("read_next"))

    journal_reader.create_journald_reader_if_missing()

    assert calls == ["seek_tail", "get_previous", "read_next"]


def test_tail_initialization_tolerates_corrupt_last_entry(mocker: MockerFixture, caplog: LogCaptureFixture) -> None:
    # A corrupt last entry can raise "Bad message" while get_previous() materializes
    # its fields; reader init must swallow it and still position at the tail.
    stats = mock.Mock()
    journal_reader = JournalReader(
        name="foo",
        config={"senders": {}},
        field_filters={},
        geoip=None,
        stats=stats,
        initial_position="tail",
        searches=[],
    )

    mocker.patch.object(PumpReader, "has_persistent_files", return_value=True)
    mocker.patch.object(PumpReader, "seek_tail")
    mocker.patch.object(PumpReader, "get_previous", side_effect=OSError("Bad message"))
    read_next = mocker.patch.object(JournalReader, "read_next")

    caplog.clear()
    journal_reader.create_journald_reader_if_missing()

    assert journal_reader.journald_reader is not None
    read_next.assert_called_once()
    assert "Corrupted log entry in foo" in [r.message for r in caplog.records]
    stats.increase.assert_any_call("journal.corrupted_log_entry", tags=mock.ANY)


def test_tail_initialization_reraises_unexpected_oserror(mocker: MockerFixture) -> None:
    # Only "Bad message" is tolerated; any other OSError must propagate.
    journal_reader = JournalReader(
        name="foo",
        config={"senders": {}},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        initial_position="tail",
        searches=[],
    )

    mocker.patch.object(PumpReader, "has_persistent_files", return_value=True)
    mocker.patch.object(PumpReader, "seek_tail")
    mocker.patch.object(PumpReader, "get_previous", side_effect=OSError("input/output error"))
    mocker.patch.object(JournalReader, "read_next")

    with pytest.raises(OSError, match="input/output error"):
        journal_reader.create_journald_reader_if_missing()


def test_invalid_seek_cursor_falls_back_to_initial_position(mocker: MockerFixture, caplog: LogCaptureFixture) -> None:
    calls = []
    journal_reader = JournalReader(
        name="foo",
        config={"senders": {}},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        seek_to="opaque",
        initial_position="tail",
        searches=[],
    )

    mocker.patch.object(PumpReader, "has_persistent_files", return_value=True)
    mocker.patch.object(PumpReader, "seek_tail", side_effect=lambda: calls.append("seek_tail"))
    mocker.patch.object(PumpReader, "get_previous", side_effect=lambda: calls.append("get_previous"))
    mocker.patch.object(JournalReader, "read_next", side_effect=lambda: calls.append("read_next"))

    with caplog.at_level(logging.WARNING):
        journal_reader.create_journald_reader_if_missing()

    assert journal_reader.journald_reader is not None
    assert calls == ["seek_tail", "get_previous", "read_next"]
    assert journal_reader.cursor is None
    assert "Reader 'foo' cannot seek to cursor 'opaque', using initial position 'tail' instead" in caplog.text


def test_invalid_seek_cursor_logs_head_when_no_initial_position(mocker: MockerFixture, caplog: LogCaptureFixture) -> None:
    journal_reader = JournalReader(
        name="foo",
        config={"senders": {}},
        field_filters={},
        geoip=None,
        stats=mock.Mock(),
        seek_to="opaque",
        initial_position=None,
        searches=[],
    )

    mocker.patch.object(PumpReader, "has_persistent_files", return_value=True)
    mocker.patch.object(JournalReader, "read_next")

    with caplog.at_level(logging.WARNING):
        journal_reader.create_journald_reader_if_missing()

    assert "using initial position 'head' instead" in caplog.text


def test_configure_readers_unorderable_cursors_means_full_sync(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    saved = {"a": make_cursor(i=1), "b": make_cursor(s=2, i=2, b=2)}
    with caplog.at_level(logging.INFO):
        pump = _pump_with_sender_cursors(tmp_path, saved, list(saved))

    try:
        assert pump.readers["a"].cursor is None
        assert "cannot be ordered" in caplog.text
        assert "full sync, sender cursors cannot be ordered (state file)" in caplog.text
        assert saved["a"] in caplog.text and saved["b"] in caplog.text
    finally:
        pump.cleanup()


def _make_max_entry_age_reader(
    *, seek_to: str | None = None, initial_position: str | int | None = None, stats: mock.Mock | None = None
) -> JournalReader:
    return JournalReader(
        name="foo",
        config={"max_entry_age_secs": 3600, "senders": {}},
        field_filters={},
        geoip=None,
        stats=stats or mock.Mock(),
        seek_to=seek_to,
        initial_position=initial_position,
        searches=[],
    )


def _patch_seeks(mocker: MockerFixture, *, landing_cursor: str | None = None) -> list[Any]:
    """Record the positioning calls; `landing_cursor` is the entry the journal is at after a realtime seek"""
    calls: list[Any] = []

    def next_cursor() -> str | None:
        calls.append("next_cursor")
        return landing_cursor

    mocker.patch.object(PumpReader, "next_cursor", side_effect=next_cursor)
    mocker.patch.object(PumpReader, "has_persistent_files", return_value=True)
    mocker.patch.object(PumpReader, "seek_cursor", side_effect=lambda cursor: calls.append(("seek_cursor", cursor)))
    mocker.patch.object(PumpReader, "seek_realtime", side_effect=lambda realtime: calls.append(("seek_realtime", realtime)))
    mocker.patch.object(PumpReader, "seek_head", side_effect=lambda: calls.append("seek_head"))
    mocker.patch.object(PumpReader, "seek_tail", side_effect=lambda: calls.append("seek_tail"))
    mocker.patch.object(PumpReader, "get_previous", side_effect=lambda: calls.append("get_previous"))
    mocker.patch.object(JournalReader, "read_next", side_effect=lambda: calls.append("read_next"))
    return calls


@pytest.mark.parametrize("max_entry_age_secs", [0, -1, "3600", 1.5, True])
def test_max_entry_age_rejects_invalid_values(max_entry_age_secs: Any) -> None:
    with pytest.raises(ValueError, match="invalid max_entry_age_secs configuration"):
        JournalReader(
            name="foo",
            config={"max_entry_age_secs": max_entry_age_secs},
            field_filters={},
            geoip=None,
            stats=mock.Mock(),
            searches=[],
        )


@pytest.mark.parametrize("max_entry_age_secs", [0, "3600"])
def test_max_entry_age_invalid_on_reload_leaves_the_running_readers_alone(tmp_path: Path, max_entry_age_secs: Any) -> None:
    config: dict[str, Any] = {"readers": {"a": {"senders": {}}, "b": {"senders": {}}}}
    journalpump_path = tmp_path / "journalpump.json"
    journalpump_path.write_text(json.dumps(config), encoding="utf-8")
    pump = JournalPump(journalpump_path)
    readers = dict(pump.readers)

    # "a" changes validly and is built before "b", whose value is the one that is rejected
    pump.config = {
        "readers": {"a": {"max_entry_age_secs": 60, "senders": {}}, "b": {"max_entry_age_secs": max_entry_age_secs}}
    }
    with pytest.raises(ValueError, match="invalid max_entry_age_secs configuration"):
        pump.handle_new_config()

    assert pump.readers == readers
    assert not pump.stale_readers


def test_max_entry_age_seeks_past_resume_cursor_older_than_max_age(mocker: MockerFixture) -> None:
    mocker.patch("time.time", return_value=10_000.0)
    old_cursor = make_cursor(i=10, t=5_000 * 1_000_000)
    landing_cursor = make_cursor(i=50, t=6_500 * 1_000_000)
    calls = _patch_seeks(mocker, landing_cursor=landing_cursor)
    journal_reader = _make_max_entry_age_reader(seek_to=old_cursor)

    journal_reader.create_journald_reader_if_missing()

    # Finding out where the seek landed stepped onto that entry, so it is seeked to again to be the next one read
    assert calls == [
        ("seek_cursor", old_cursor),
        ("seek_realtime", 6_400 * 1_000_000),
        "next_cursor",
        ("seek_cursor", landing_cursor),
    ]


def test_max_entry_age_keeps_resume_cursor_when_realtime_seek_lands_before_it(mocker: MockerFixture) -> None:
    """The clock was set back after the landing entry was written, so it is stamped newer than the entries after it"""
    mocker.patch("time.time", return_value=10_000.0)
    old_cursor = make_cursor(i=10, t=5_000 * 1_000_000)
    already_sent_cursor = make_cursor(i=4, t=7_000 * 1_000_000)
    calls = _patch_seeks(mocker, landing_cursor=already_sent_cursor)
    journal_reader = _make_max_entry_age_reader(seek_to=old_cursor)

    journal_reader.create_journald_reader_if_missing()

    assert calls[-2:] == [("seek_cursor", old_cursor), "read_next"]


def test_max_entry_age_keeps_resume_cursor_when_realtime_seek_lands_on_unordered_entry(mocker: MockerFixture) -> None:
    """Another sequence and boot cannot be ordered against the cursor, the landing entry may already have been sent"""
    mocker.patch("time.time", return_value=10_000.0)
    old_cursor = make_cursor(s=1, i=10, b=1, t=5_000 * 1_000_000)
    unordered_cursor = make_cursor(s=2, i=50, b=2, t=7_000 * 1_000_000)
    calls = _patch_seeks(mocker, landing_cursor=unordered_cursor)
    journal_reader = _make_max_entry_age_reader(seek_to=old_cursor)

    journal_reader.create_journald_reader_if_missing()

    assert calls[-2:] == [("seek_cursor", old_cursor), "read_next"]


def test_max_entry_age_realtime_seek_past_journal_end_is_kept(mocker: MockerFixture) -> None:
    mocker.patch("time.time", return_value=10_000.0)
    old_cursor = make_cursor(i=10, t=5_000 * 1_000_000)
    calls = _patch_seeks(mocker, landing_cursor=None)
    journal_reader = _make_max_entry_age_reader(seek_to=old_cursor)

    journal_reader.create_journald_reader_if_missing()

    assert calls == [("seek_cursor", old_cursor), ("seek_realtime", 6_400 * 1_000_000), "next_cursor"]


def test_max_entry_age_resumes_from_recent_cursor(mocker: MockerFixture) -> None:
    mocker.patch("time.time", return_value=10_000.0)
    recent_cursor = make_cursor(t=9_000 * 1_000_000)
    calls = _patch_seeks(mocker)
    journal_reader = _make_max_entry_age_reader(seek_to=recent_cursor)

    journal_reader.create_journald_reader_if_missing()

    assert calls == [("seek_cursor", recent_cursor), "read_next"]


@pytest.mark.parametrize("initial_position", [None, "head"])
def test_max_entry_age_seeks_past_old_journal_head(mocker: MockerFixture, initial_position: str | None) -> None:
    mocker.patch("time.time", return_value=10_000.0)
    calls = _patch_seeks(mocker)
    journal_reader = _make_max_entry_age_reader(initial_position=initial_position)

    journal_reader.create_journald_reader_if_missing()

    assert calls == [("seek_realtime", 6_400 * 1_000_000)]


def test_max_entry_age_keeps_tail_initial_position(mocker: MockerFixture) -> None:
    calls = _patch_seeks(mocker)
    journal_reader = _make_max_entry_age_reader(initial_position="tail")

    journal_reader.create_journald_reader_if_missing()

    assert calls == ["seek_tail", "get_previous", "read_next"]


@pytest.mark.parametrize(("realtime", "is_sent"), [(6_399.0, False), (6_400.0, True), (9_999.0, True)])
def test_max_entry_age_skips_old_entries(mocker: MockerFixture, realtime: float, is_sent: bool) -> None:
    mocker.patch("time.time", return_value=10_000.0)
    reader = _make_max_entry_age_reader()
    sender = mock.Mock()
    sender.field_filter = FieldFilter("filter_a", {"fields": ["MESSAGE"]})
    sender.extra_field_values = {}
    sender.msg_buffer = MsgBuffer()
    sender.unit_log_levels = None
    reader.senders = {"my_sender": sender}
    jobject = JournalObject(entry={"MESSAGE": "Hello", "__REALTIME_TIMESTAMP": realtime}, cursor="10")

    result = JournalObjectHandler(jobject, reader, mock.Mock()).process()

    assert result.has_more is True
    assert bool(sender.msg_buffer.messages) is is_sent
    assert reader.skipped_old_entries == (0 if is_sent else 1)


def test_max_entry_age_reports_skipped_entries(mocker: MockerFixture) -> None:
    stats = mock.Mock()
    reader = _make_max_entry_age_reader(stats=stats)
    reader.skipped_old_entries = 5
    reader.skipped_old_entries_last_send = 0.0

    reader.report_skipped_old_entries()

    stats.increase.assert_called_once_with("journal.skipped_old_entry", 5, tags=mock.ANY)
    assert reader.skipped_old_entries == 0
