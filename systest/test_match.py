# Copyright 2026, Aiven, https://aiven.io/
#
# This file is under the Apache License, Version 2.0.
# See the file `LICENSE` for details.

from .journalpump_process import JournalpumpProcess
from .util import syslog_collector, wait_for
from collections import Counter
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from systemd import journal
from typing import Any

import json
import operator
import os

PREFIX = "jp-match"


def _rsyslog_senders(port: int) -> dict[str, Any]:
    return {"out": {"output_type": "rsyslog", "rsyslog_server": "127.0.0.1", "rsyslog_port": port}}


def _send_entries(identifier: str) -> None:
    journal.send(f"{PREFIX} blue-1", SYSLOG_IDENTIFIER=identifier, TEST_MARK="blue")
    journal.send(f"{PREFIX} other-1", SYSLOG_IDENTIFIER=identifier, TEST_MARK="other")
    journal.send(f"{PREFIX} unmarked-1", SYSLOG_IDENTIFIER=identifier)
    journal.send(f"{PREFIX} blue-2", SYSLOG_IDENTIFIER=identifier, TEST_MARK="blue")
    # Each reader walks the journal in order and keeps exactly one of these: once it arrives, every entry before it
    # has been handled by that reader
    journal.send(f"{PREFIX} end-blue", SYSLOG_IDENTIFIER=identifier, TEST_MARK="blue")
    journal.send(f"{PREFIX} end-unmarked", SYSLOG_IDENTIFIER=identifier)


def _run(
    tmp_path: Path, *, top_level: dict[str, Any], readers: dict[str, dict[str, Any]], expected: dict[str, list[str]]
) -> None:
    config_path = tmp_path / "journalpump.json"
    identifier = f"{PREFIX}-{os.getpid()}-{os.urandom(4).hex()}"
    with ExitStack() as stack:
        collectors = {name: stack.enter_context(syslog_collector(PREFIX)) for name in readers}
        journalpump_process = stack.enter_context(JournalpumpProcess())
        config: dict[str, Any] = {
            **top_level,
            "json_state_file_path": str(tmp_path / "journalpump_state.json"),
            "readers": {
                name: {
                    **reader,
                    "journald_filters": [f"SYSLOG_IDENTIFIER={identifier}"],
                    "senders": _rsyslog_senders(collectors[name][0]),
                }
                for name, reader in readers.items()
            },
        }
        config_path.write_text(json.dumps(config), encoding="utf-8")
        journalpump_process.start(config_path)

        _send_entries(identifier)

        for name, (_, messages) in collectors.items():
            end = expected[name][-1]
            assert wait_for(partial(operator.contains, messages, end), timeout=30), (
                f"expected {end!r} at reader {name!r} within 30s, delivered so far: {messages}"
            )

    for name, (_, messages) in collectors.items():
        assert Counter(messages) == Counter(expected[name]), f"reader {name!r} delivered {messages}"


def test_reader_match_operations(tmp_path: Path) -> None:
    _run(
        tmp_path,
        top_level={},
        readers={
            "eq_value": {"match_key": "TEST_MARK", "match_value": "blue"},
            "eq_explicit": {"match_key": "TEST_MARK", "match_value": "blue", "match_operation": "eq"},
            "ne_value": {"match_key": "TEST_MARK", "match_value": "blue", "match_operation": "ne"},
            "eq_absent": {"match_key": "TEST_MARK"},
            "ne_absent": {"match_key": "TEST_MARK", "match_operation": "ne"},
            "exists": {"match_key": "TEST_MARK", "match_operation": "exists"},
            "not_exists": {"match_key": "TEST_MARK", "match_operation": "not_exists"},
            "no_match": {},
        },
        expected={
            "eq_value": ["blue-1", "blue-2", "end-blue"],
            "eq_explicit": ["blue-1", "blue-2", "end-blue"],
            "ne_value": ["other-1", "unmarked-1", "end-unmarked"],
            "eq_absent": ["unmarked-1", "end-unmarked"],
            "ne_absent": ["blue-1", "other-1", "blue-2", "end-blue"],
            "exists": ["blue-1", "other-1", "blue-2", "end-blue"],
            "not_exists": ["unmarked-1", "end-unmarked"],
            "no_match": ["blue-1", "other-1", "unmarked-1", "blue-2", "end-blue", "end-unmarked"],
        },
    )


def test_top_level_match_operation_applies_to_every_reader(tmp_path: Path) -> None:
    _run(
        tmp_path,
        top_level={"match_key": "TEST_MARK", "match_value": "blue", "match_operation": "ne"},
        readers={"first": {}, "second": {}},
        expected={
            "first": ["other-1", "unmarked-1", "end-unmarked"],
            "second": ["other-1", "unmarked-1", "end-unmarked"],
        },
    )
