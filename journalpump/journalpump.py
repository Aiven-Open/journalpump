# Copyright 2015, Aiven, https://aiven.io/
#
# This file is under the Apache License, Version 2.0.
# See the file `LICENSE` for details.
from __future__ import annotations

from . import geohash, statsd
from .cursor import JournalCursor, parse_seqnum, pick_resume_cursor
from .daemon import ServiceDaemon
from .senders import get_sender_class
from .senders.base import LogSender, MAX_KAFKA_MESSAGE_SIZE, Tagged
from .types import GeoIPProtocol, LOG_SEVERITY_MAPPING
from .util import atomic_replace_file, default_json_serialization
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from functools import lru_cache, reduce
from pathlib import Path
from systemd import journal
from typing import Any, assert_never, cast, NamedTuple

import copy
import datetime
import fnmatch
import json
import logging
import os
import select
import time
import uuid

# NOTE: make sure to use google-re >= 1.1 if this is enabled.
if os.environ.get("USE_RE2"):
    import re2 as re
else:
    import re

_5_MB = 5 * 1024 * 1024
CHUNK_SIZE = 5000
TRUNCATED_MESSAGE_PREVIEW_SIZE = 1024
SENDER_STOP_TIMEOUT = 30.0  # seconds to wait for in-flight sender batches when stopping readers
# Top-level settings that readers and their senders take when they are built. Readers keep them
# until they are rebuilt, so a change to any of these needs a rebuild just like the readers section.
READER_SETTINGS = (
    "field_filters",
    "msg_buffer_max_bytes",
    "msg_buffer_max_length",
    "statsd",
    "tags",
    "unit_log_levels",
)


def _convert_uuid(s: bytes) -> str:
    return str(uuid.UUID(s.decode()))


def convert_mon(s: object) -> None:  # pylint: disable=unused-argument
    return None


def convert_realtime(t: Any) -> float:
    return int(t) / 1000000.0  # Stock systemd transforms these into datetimes


converters: dict[str, Callable[[Any], Any]] = {
    "CODE_LINE": int,
    "COREDUMP_TIMESTAMP": convert_realtime,
    "MESSAGE_ID": _convert_uuid,
    "PRIORITY": int,
    "_AUDIT_ID": int,
    "_AUDIT_LOGINUID": int,
    "_AUDIT_SESSION": int,
    "_AUDIT_TYPE": int,
    "_BOOT_ID": _convert_uuid,
    "_GID": int,
    "_MACHINE_ID": _convert_uuid,
    "_PID": int,
    "_SOURCE_MONOTONIC_TIMESTAMP": convert_mon,
    "_SOURCE_REALTIME_TIMESTAMP": convert_realtime,
    "__MONOTONIC_TIMESTAMP": convert_mon,
    "__REALTIME_TIMESTAMP": convert_realtime,
}


class SingleMessageReadResult(NamedTuple):
    has_more: bool
    bytes_read: int | None


class MessagesReadResult(NamedTuple):
    exhausted: bool
    lines_read: int


class JournalObject:
    def __init__(self, cursor: str | None = None, entry: dict[str, Any] | None = None) -> None:
        self.cursor = cursor
        self.entry: dict[str, Any] = entry or {}


class PumpReader(journal.Reader):
    def convert_entry(self, entry: Mapping[str, Any]) -> dict[str, Any]:
        """Faster journal lib _convert_entry replacement"""
        output: dict[str, Any] = {}
        for key, value in entry.items():
            convert = converters.get(key)
            if convert is not None:
                try:
                    value = convert(value)
                except ValueError:
                    pass
            if isinstance(value, bytes):
                try:
                    value = bytes.decode(value)
                except UnicodeDecodeError:
                    pass

            output[key] = value

        return output

    def get_next(self, skip: int = 1) -> JournalObject | None:
        # pylint: disable=no-member, protected-access
        """Private get_next implementation that doesn't store the cursor since we don't want it"""
        if super()._next(skip):
            entry = super()._get_all()
            if entry:
                entry["__REALTIME_TIMESTAMP"] = self._get_realtime()
                cursor = self._get_cursor()
                seqnum = parse_seqnum(cursor)
                if seqnum is not None:
                    entry["__SEQNUM"] = seqnum
                return JournalObject(cursor=cursor, entry=self.convert_entry(entry))

        return None

    def next_cursor(self) -> str | None:
        # pylint: disable=no-member, protected-access
        """Step to the next entry and return its cursor without reading its fields, or None at the journal end"""
        if super()._next(1):
            return cast(str, self._get_cursor())
        return None


class JournalReader(Tagged):
    def __init__(
        self,
        *,
        name: str,
        config: dict[str, Any],
        field_filters: dict[str, FieldFilter],
        geoip: GeoIPProtocol | None,
        stats: statsd.StatsClient | None,
        unit_log_levels: dict[str, UnitLogLevel] | None = None,
        tags: dict[str, str] | None = None,
        seek_to: str | None = None,
        msg_buffer_max_length: int = 50000,
        msg_buffer_max_bytes: int = _5_MB,
        searches: Any = None,
        initial_position: str | int | None = None,
    ) -> None:
        Tagged.__init__(self, tags, reader=name)
        self.log = logging.getLogger(f"JournalReader:{name}")
        self.name = name
        self.msg_buffer_max_length = msg_buffer_max_length
        self.msg_buffer_max_bytes = msg_buffer_max_bytes
        self.initial_position = initial_position
        self.read_bytes = 0
        self.read_lines = 0
        self._last_sent_read_lines = 0
        self._last_sent_read_bytes = 0
        self._sent_bytes_diff = 0
        self._sent_lines_diff = 0
        self.last_stats_print_time = time.monotonic()
        self.geoip = geoip
        self.config = config
        self.field_filters = field_filters
        self.unit_log_levels = unit_log_levels
        self.stats = stats
        self.cursor = seek_to
        self.journald_reader: PumpReader | None = None
        self.last_journald_create_attempt = 0.0
        self.running = True
        self.senders: dict[str, LogSender] = {}
        self._initialized_senders: set[str] = set()
        self._failed_senders: int = 0
        self.last_stats_send_time = time.monotonic()
        self.last_journal_msg_time = time.monotonic()
        self.persistent_gauges: dict[str, tuple[int, dict[str, str]]] = {}
        self.searches = list(self._build_searches(searches or []))
        self.secret_filter_matches = 0
        self.secret_filters = self._validate_and_build_secret_filters(config)
        self.secret_filter_metrics = self._configure_secret_filter_metrics(config)
        self.secret_filter_metric_last_send = time.monotonic()
        self._is_ready = True
        self.threshold_for_metric_emit = self._configure_threshold_for_metric_emit(config)
        self.max_entry_age_secs = self.parse_max_entry_age(config)
        self.match = Match.from_config(config)
        self.skipped_old_entries = 0
        self.skipped_old_entries_last_send = time.monotonic()

    def invalidate(self) -> None:
        """
        Should be called when reader has stale information about files present
        e.g. some journal files were deleted and we need to release file descriptors.
        """
        if self.journald_reader:
            self.journald_reader.close()
            self.journald_reader = None

    def fileno(self) -> int | None:
        return self.journald_reader and self.journald_reader.fileno()

    def create_journald_reader_if_missing(self) -> None:
        if not self.journald_reader and time.monotonic() - self.last_journald_create_attempt > 2:
            self.last_journald_create_attempt = time.monotonic()
            self.journald_reader = self.get_reader(seek_to=self.cursor)

    @property
    def is_ready(self) -> bool:
        return bool(self.journald_reader and self._is_ready)

    def get_write_limit_bytes(self) -> int:
        if self._failed_senders and not self.senders:
            return 0

        if not self.senders:
            # Some readers are only used for collecting stats about occurencies
            # of a pattern string in logs
            return _5_MB

        return self.msg_buffer_max_bytes - max(s.msg_buffer.buffer_size for s in self.senders.values())

    def get_write_limit_message_count(self) -> int:
        if self._failed_senders and not self.senders:
            return 0

        if not self.senders:
            # Some readers are only used for collecting stats about occurencies
            # of a pattern string in logs
            return CHUNK_SIZE

        return self.msg_buffer_max_length - max(len(s.msg_buffer) for s in self.senders.values())

    def update_status(self) -> None:
        self.create_journald_reader_if_missing()

        sender_over_limit = self.get_write_limit_message_count() <= 0
        if self.msg_buffer_max_bytes:
            sender_over_limit |= self.get_write_limit_bytes() <= 0

        if not self._is_ready and not sender_over_limit:
            self.log.info(
                "Message buffer size under threshold for all senders, ready to process journal for %r",
                self.name,
            )
            self._is_ready = True
        elif self._is_ready and sender_over_limit:
            self.log.info(
                "Message buffer size for at least one sender over threshold, pause processing journal for %r",
                self.name,
            )
            self._is_ready = False

    def request_stop(self) -> None:
        self.running = False
        for sender in self.senders.values():
            sender.request_stop()

    def join_senders(self, deadline: float) -> None:
        for sender in self.senders.values():
            if sender.is_alive():
                sender.join(timeout=max(0.0, deadline - time.monotonic()))

    def close(self) -> None:
        if self.journald_reader:
            self.journald_reader.close()

    def initialize_senders(self) -> None:
        configured_senders = self.config.get("senders", {})
        tags: dict[str, str] = {}
        for sender_name, sender_config in configured_senders.items():
            if sender_name in self._initialized_senders:
                continue
            sender_class = get_sender_class(sender_config["output_type"])

            field_filter = None
            if sender_config.get("field_filter", None):
                field_filter = self.field_filters[sender_config["field_filter"]]

            unit_log_levels = None
            if sender_config.get("unit_log_level", None) and self.unit_log_levels is not None:
                unit_log_levels = self.unit_log_levels[sender_config["unit_log_level"]]

            extra_field_values = sender_config.get("extra_field_values", {})

            if not isinstance(extra_field_values, dict):
                self.log.warning(
                    "Extra_field_values: %r not a dictionary object, ignoring",
                    extra_field_values,
                )
                extra_field_values = {}
            try:
                sender = sender_class(
                    config=sender_config,
                    field_filter=field_filter,
                    unit_log_levels=unit_log_levels,
                    extra_field_values=extra_field_values,
                    msg_buffer_max_length=self.msg_buffer_max_length,
                    name=sender_name,
                    reader=self,
                    stats=self.stats,
                    tags=self.make_tags(),
                    sent_cursor=self.cursor,
                )
            except Exception:  # pylint: disable=broad-except
                # If sender init fails, log exception, don't start() the sender
                # and don't add it to self.senders dict. A metric about senders that
                # failed to start is sent at the end of this method
                self.log.exception("Sender %r failed to initialize", sender_name)
            else:
                self._initialized_senders.add(sender_name)
                sender.start()
                self.senders[sender_name] = sender

        self._failed_senders = len(configured_senders) - len(self._initialized_senders)

        # We might not re-emit this metrics for a long time, as it depends on the user
        # modifying their configuration file. This metric should stay current until
        # this occurs, or we exit.
        self.set_persistent_gauge(metric="sender.failed_to_start", value=self._failed_senders, tags=self.make_tags(tags))

    def set_persistent_gauge(self, *, metric: str, value: int, tags: dict[str, str]) -> None:
        """Set/update a metric level (and tags) for a given metric.
        These values will be periodically re-sent, ensuring the value
        is not discarded by the statsd server.
        """
        old_value, _ = self.persistent_gauges.get(metric, (None, None))
        self.persistent_gauges[metric] = (value, tags)
        if value == 0 and old_value and self.stats is not None:
            # Zeros won't be resent by the loop so we send them only once.
            # However, only should send 0 when the previous value exists and is non-zero.
            self.stats.gauge(metric, value=value, tags=tags)

    def get_state(self) -> dict[str, Any]:
        sender_state = {name: sender.get_state() for name, sender in self.senders.items()}
        search_state = {search["name"]: search.get("hits", 0) for search in self.searches}
        return {
            "cursor": self.cursor,
            "searches": search_state,
            "senders": sender_state,
            "total_lines": self.read_lines,
            "total_bytes": self.read_bytes,
        }

    def report_secret_filter_metrics(self) -> None:
        now = time.monotonic()
        if (now - self.last_stats_send_time) < 10.0:
            return
        if not self.secret_filter_matches:
            return
        if self.stats is None:
            return
        tags = self.make_tags()
        self.stats.increase("journal.secret_filter_match", self.secret_filter_matches, tags=tags)
        self.secret_filter_matches = 0
        self.secret_filter_metric_last_send = now

    def report_skipped_old_entries(self) -> None:
        now = time.monotonic()
        if (now - self.skipped_old_entries_last_send) < 10.0:
            return
        if not self.skipped_old_entries:
            return
        self.log.info(
            "Skipped %r journal entries older than max_entry_age_secs %rs",
            self.skipped_old_entries,
            self.max_entry_age_secs,
        )
        if self.stats is not None:
            self.stats.increase("journal.skipped_old_entry", self.skipped_old_entries, tags=self.make_tags())
        self.skipped_old_entries = 0
        self.skipped_old_entries_last_send = now

    def is_within_max_entry_age(self, entry: Mapping[str, Any]) -> bool:
        """False, and counted as skipped, if the entry is older than max_entry_age_secs"""
        if self.max_entry_age_secs is None:
            return True
        realtime = entry.get("__REALTIME_TIMESTAMP")
        if not isinstance(realtime, (int, float)):
            return True
        if realtime >= time.time() - self.max_entry_age_secs:
            return True
        self.skipped_old_entries += 1
        return False

    def inc_line_stats(self, *, journal_lines: int, journal_bytes: int) -> None:
        self.read_bytes += journal_bytes
        self.read_lines += journal_lines

        now = time.monotonic()
        if (now - self.last_stats_send_time) < 10.0:
            # Do not send stats too often
            return

        tags = self.make_tags()
        if self.stats is not None:
            self.stats.gauge("journal.last_read_ago", value=now - self.last_journal_msg_time, tags=tags)
            self.stats.gauge("journal.read_lines", value=self.read_lines, tags=tags)
            self.stats.gauge("journal.read_bytes", value=self.read_bytes, tags=tags)

        self.last_stats_send_time = now
        self._sent_lines_diff += self.read_lines - self._last_sent_read_lines
        self._sent_bytes_diff += self.read_bytes - self._last_sent_read_bytes
        if now - self.last_stats_print_time > 120:
            self.log.info(
                "Processed %r journal lines (%r bytes)",
                self._sent_lines_diff,
                self._sent_bytes_diff,
            )
            self._sent_lines_diff = 0
            self._sent_bytes_diff = 0
            self.last_stats_print_time = now

        self._last_sent_read_lines = self.read_lines
        self._last_sent_read_bytes = self.read_bytes

        for sender in self.senders.values():
            sender.refresh_stats()

    def read_next(self) -> JournalObject | None:
        """Read next message from journal reader."""
        if not self.journald_reader:
            return None

        try:
            jobject: JournalObject = cast(JournalObject, next(self.journald_reader))
        except OSError as ex:
            if "Bad message" in str(ex):
                tags = self.make_tags()
                if self.stats is not None:
                    self.stats.increase("journal.corrupted_log_entry", tags=tags)
                self.log.warning("Corrupted log entry in %s", self.name)
                return None
            raise
        except StopIteration:
            self.log.debug("No more journal entries to read")
            return None

        if jobject.cursor:
            self.cursor = jobject.cursor
            self.last_journal_msg_time = time.monotonic()

        return jobject

    def _seek_to_cursor(self, reader: PumpReader, cursor: str) -> bool:
        """Seek to the cursor; False if journald rejects it"""
        try:
            reader.seek_cursor(cursor)  # pylint: disable=no-member
        except ValueError as ex:
            self.log.warning(
                "Reader %r cannot seek to cursor %r, using initial position %r instead: %s",
                self.name,
                cursor,
                "head" if self.initial_position is None else self.initial_position,
                ex,
            )
            return False
        return True

    def get_reader(self, seek_to: str | None = None) -> PumpReader | None:
        """Return an initialized reader or None"""
        if self.journald_reader:
            return self.journald_reader

        # convert named flags e.g. "SYSTEM" to integer values
        journal_flags = self.config.get("journal_flags")
        if isinstance(journal_flags, list):
            journal_flags = reduce(
                lambda a, b: a | b,
                [getattr(journal, flag.strip()) for flag in journal_flags],
            )

        try:
            reader_kwargs: dict[str, Any] = {
                "files": self.config.get("journal_files"),
                "flags": journal_flags,
                "path": self.config.get("journal_path"),
            }
            namespace = self.config.get("journal_namespace")
            if namespace:
                reader_kwargs["namespace"] = namespace
            self.journald_reader = PumpReader(**reader_kwargs)
            if not (self.journald_reader.has_persistent_files() or self.journald_reader.has_runtime_files()):
                # If journal files are not ready (e.g. files with namespace are not yet created), reader won't fail,
                # it will silently not deliver anything. We don't want this - return None to re-create reader later
                self.log.warning("Journal files for %r are not yet available", self.name)
                self.journald_reader.close()
                self.journald_reader = None
                return None
        except FileNotFoundError as ex:
            self.log.warning(
                "Journal for %r not available yet: %s: %s",
                self.name,
                ex.__class__.__name__,
                ex,
            )
            return None

        if seek_to and not self._seek_to_cursor(self.journald_reader, seek_to):
            seek_to = self.cursor = None
        min_realtime = self._min_realtime_usec()
        if min_realtime is not None and self._starts_before(seek_to=seek_to, min_realtime=min_realtime):
            self.log.info(
                "Reader %r skipping journal entries older than max_entry_age_secs %rs, seeking to realtime %r",
                self.name,
                self.max_entry_age_secs,
                min_realtime,
            )
            self.journald_reader.seek_realtime(min_realtime)
            if seek_to:
                self._keep_realtime_seek_after_cursor(self.journald_reader, resume_cursor=seek_to)
        elif seek_to:
            # Now the cursor points to the last read item, step over it so that we
            # do not read the same item twice
            self.read_next()
        elif self.initial_position == "tail":
            self.journald_reader.seek_tail()
            # sd_journal_next() is not allowed immediately after sd_journal_seek_tail();
            # call get_previous() first to land on the last entry, then read_next()
            # to step past it and position at the true tail.
            try:
                self.journald_reader.get_previous()
            except OSError as ex:
                # A corrupt last entry can raise "Bad message" while materializing
                # fields; the cursor has still advanced, so handle it like
                # read_next() and carry on instead of failing reader init.
                if "Bad message" not in str(ex):
                    raise
                if self.stats is not None:
                    self.stats.increase("journal.corrupted_log_entry", tags=self.make_tags())
                self.log.warning("Corrupted log entry in %s", self.name)
            self.read_next()
        elif self.initial_position == "head":
            self.journald_reader.seek_head()
        elif isinstance(self.initial_position, int):
            # Seconds from the current boot time
            self.journald_reader.seek_monotonic(self.initial_position)

        # Only do the initial seek once when the pump is started for the first time,
        # the rest of the seeks will be to the last known cursor position
        self.initial_position = None

        for unit_to_match in self.config.get("units_to_match", []):
            self.journald_reader.add_match(_SYSTEMD_UNIT=unit_to_match)
        for journald_filter in self.config.get("journald_filters", []):
            self.journald_reader.add_match(journald_filter)
        self.initialize_senders()

        return self.journald_reader

    def _keep_realtime_seek_after_cursor(self, reader: PumpReader, *, resume_cursor: str) -> None:
        """Go back to the resume cursor unless the realtime seek is known to have landed after it

        Journal order is not realtime order once the clock has been set back: entries written before the resume
        cursor can be stamped newer than it, and a realtime seek finds those first. Reading on from there would
        send them again, so the cursor is kept and the old entries after it are skipped one by one instead.
        The same is done when the landing entry cannot be ordered against the cursor, e.g. it is in another
        sequence and boot, as it may have been sent already.
        """
        landed_cursor = reader.next_cursor()
        if landed_cursor is None:
            # Nothing is stamped new enough yet, entries written from now on are the first ones to be read
            return
        if not JournalCursor(resume_cursor).is_known_before(JournalCursor(landed_cursor)):
            self.log.warning(
                "Reader %r realtime seek landed on %r, not known to be after the resume cursor %r, "
                "resuming from the cursor instead",
                self.name,
                landed_cursor,
                resume_cursor,
            )
            reader.seek_cursor(resume_cursor)  # pylint: disable=no-member
            # Step over the last read item, as when resuming without max_entry_age_secs
            self.read_next()
            return
        # Finding the landing entry stepped onto it, seek to it again so that it is the next one read
        reader.seek_cursor(landed_cursor)  # pylint: disable=no-member

    def _min_realtime_usec(self) -> int | None:
        """Oldest realtime in microseconds an entry may have to be read, or None if age is not limited"""
        if self.max_entry_age_secs is None:
            return None
        return int((time.time() - self.max_entry_age_secs) * 1_000_000)

    def _starts_before(self, *, seek_to: str | None, min_realtime: int) -> bool:
        """True if the reader would start reading before min_realtime, so it can seek forward instead"""
        if seek_to:
            return JournalCursor(seek_to).is_realtime_before(min_realtime)
        # "tail" starts at the newest entry, and a monotonic position is relative to the boot, not to realtime.
        # Entries read from there that are too old are still skipped one by one.
        return self.initial_position in {None, "head"}

    def ip_to_geohash(self, tags: dict[str, str], args: list[str]) -> str:
        """ip_to_geohash(ip_tag_name,precision) -> Convert IP address to geohash"""
        if self.geoip is None:
            return ""
        if len(args) > 1:
            precision = int(args[1])
        else:
            precision = 8
        ip = tags[args[0]]
        res = self.geoip.city(ip)
        if not res:
            return ""

        loc = res.location
        if loc.latitude is None or loc.longitude is None:
            return ""
        return geohash.encode(loc.latitude, loc.longitude, precision)  # pylint: disable=no-member

    def _build_searches(self, searches: Any) -> Iterator[dict[str, Any]]:
        """
        Pre-generate regex objects and tag value conversion methods for searches
        """
        # Example:
        # {"name": "service_stop", "tags": {"foo": "bar"}, "fields": {"MESSAGE": "Stopped target (?P<target>.+)\\."}}
        re_op = re.compile("(?P<func>[a-z_]+)\\((?P<args>[a-z0-9_,]+)\\)")
        funcs = {
            "ip_to_geohash": self.ip_to_geohash,
        }
        for search in searches:
            output = copy.deepcopy(search)
            output.setdefault("tags", {})
            output.setdefault("fields", {})
            message_pattern = output["fields"].pop("MESSAGE", None)
            for name, pattern in sorted(output["fields"].items()):
                output["fields"][name] = re.compile(pattern)
            if message_pattern:
                output["fields"]["MESSAGE"] = re.compile(message_pattern)

            for tag, value in output["tags"].items():
                if "(" in value or ")" in value:
                    # Tag uses a method conversion call, e.g. "ip_to_geohash(ip_address,5)"
                    match = re_op.search(value)
                    if not match:
                        raise ValueError(f"Invalid tag function tag value {value!r}")
                    func_name = match.groupdict()["func"]
                    try:
                        f = funcs[func_name]  # pylint: disable=unused-variable
                    except KeyError as ex:
                        raise ValueError(f"Unknown tag function {func_name!r} in {value!r}") from ex
                    args = match.groupdict()["args"].split(",")  # pylint: disable=unused-variable

                    def value_func(tags: dict[str, str], f: Any = f, args: list[str] = args) -> str:  # pylint: disable=undefined-variable
                        return f(tags, args)

                    output["tags"][tag] = value_func

            yield output

    def _configure_secret_filter_metrics(self, config: dict[str, Any]) -> bool:
        return config.get("secret_filter_metrics") is True

    def _validate_and_build_secret_filters(self, config: dict[str, Any]) -> list[dict[str, Any]]:
        secret_filters = config.get("secret_filters")
        if secret_filters is None:
            return []

        if not isinstance(secret_filters, list):
            # ValueError, not the TypeError ruff suggests: every rejection of this config key
            # raises ValueError, and callers distinguish bad config by that one type.
            raise ValueError("invalid secret_filters configuration - must be a list")  # noqa: TRY004

        compiled_filters: list[dict[str, Any]] = []
        for secret_filter in secret_filters:
            if secret_filter.get("replacement") is None:
                raise ValueError("invalid secret_filters configuration - missing field 'replacement'")

            if secret_filter.get("pattern") is None:
                raise ValueError("invalid secret_filters configuration - missing field 'pattern'")

            try:
                compiled_pattern = re.compile(secret_filter["pattern"])
            except re.error as e:
                raise ValueError("invalid secret_filters configuration - invalid regex") from e

            compiled_filters.append({**secret_filter, "compiled_pattern": compiled_pattern})

        return compiled_filters

    def _configure_threshold_for_metric_emit(self, config: dict[str, Any]) -> int:
        return int(config.get("threshold_for_metric_emit", 10))

    @staticmethod
    def parse_max_entry_age(config: Mapping[str, Any]) -> int | None:
        max_entry_age_secs = config.get("max_entry_age_secs")
        if max_entry_age_secs is None:
            return None
        if isinstance(max_entry_age_secs, bool) or not isinstance(max_entry_age_secs, int) or max_entry_age_secs <= 0:
            raise ValueError("invalid max_entry_age_secs configuration - must be a positive integer")
        return max_entry_age_secs

    def perform_searches(self, jobject: JournalObject) -> dict[str, Any]:
        entry = jobject.entry
        results: dict[str, Any] = {}
        byte_fields: dict[str, str] = {}
        for search in self.searches:
            all_match = True
            tags: dict[str, str] = {}
            for field, regex in search["fields"].items():
                line = entry.get(field, "")

                if isinstance(line, int):
                    line = str(line)

                if not line:
                    all_match = False
                    break

                if isinstance(line, bytes):
                    if field in byte_fields:
                        line = byte_fields[field]
                    else:
                        try:
                            line = line.decode("utf-8")
                        except UnicodeDecodeError:
                            # best-effort decode failed
                            all_match = False
                            break
                        byte_fields[field] = line

                start_time = time.perf_counter()
                match = regex.search(line)
                regex_search_duration = time.perf_counter() - start_time
                if regex_search_duration > self.threshold_for_metric_emit:
                    if self.stats is not None:
                        self.stats.gauge(
                            metric="journal.perform_search_regex_duration",
                            value=regex_search_duration,
                            tags=self.make_tags({"regex": regex.pattern}),
                        )
                    self.log.info("Slow regex search: %s for duration %s seconds", regex, regex_search_duration)
                if not match:
                    all_match = False
                    break
                field_values = match.groupdict()
                for tag, value in field_values.items():
                    tags[tag] = value

            if not all_match:
                continue

            # add static tags + possible callables
            for tag, value in search.get("tags", {}).items():
                if callable(value):
                    tags[tag] = value(tags)
                else:
                    tags[tag] = value

            results[search["name"]] = tags
            if self.stats:
                self.stats.increase(search["name"], tags=self.make_tags(tags))
            search["hits"] = search.get("hits", 0) + 1
        return results

    def check_match(self, entry: Mapping[str, Any]) -> bool:
        return self.match is None or self.match.check(entry)


class MatchOperation(StrEnum):
    EQ = "eq"
    NE = "ne"
    EXISTS = "exists"
    NOT_EXISTS = "not_exists"

    @classmethod
    def parse(cls, raw: object) -> MatchOperation:
        if isinstance(raw, str):
            try:
                return cls(raw)
            except ValueError:
                pass
        raise ValueError(f"invalid match_operation {raw!r} - must be one of: {', '.join(cls)}")


@dataclass(frozen=True, slots=True)
class Match:
    key: str
    value: Any = None
    operation: MatchOperation = MatchOperation.EQ

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> Match | None:
        key = config.get("match_key")
        raw_operation = config.get("match_operation")
        value = config.get("match_value")
        if raw_operation is None:
            return cls(key=key, value=value) if key else None
        operation = MatchOperation.parse(raw_operation)
        if not key:
            raise ValueError("match_operation needs match_key")
        if operation in (MatchOperation.EXISTS, MatchOperation.NOT_EXISTS) and value is not None:
            raise ValueError(f"match_operation {operation.value!r} does not take a match_value")
        return cls(key=key, value=value, operation=operation)

    def check(self, entry: Mapping[str, Any]) -> bool:
        match self.operation:
            case MatchOperation.EQ:
                return entry.get(self.key) == self.value
            case MatchOperation.NE:
                return entry.get(self.key) != self.value
            case MatchOperation.EXISTS:
                return self.key in entry
            case MatchOperation.NOT_EXISTS:
                return self.key not in entry
            case _:
                assert_never(self.operation)


class FieldFilter:
    def __init__(self, name: str, config: dict[str, Any]) -> None:
        self.name = name
        self.whitelist = config.get("type", "whitelist") == "whitelist"
        self.fields = [f.lstrip("_").lower() for f in config["fields"]]

    def filter_fields(self, data: Mapping[str, Any]) -> dict[str, Any]:
        return {name: val for name, val in data.items() if (name.lstrip("_").lower() in self.fields) is self.whitelist}


class UnitLogLevel:
    def __init__(self, name: str, config: list[dict[str, str]]) -> None:
        self.name = name
        self.levels = tuple((level["service_glob"], level["log_level"]) for level in config)

    def filter_by_level(self, data: dict[str, Any] | bytes) -> dict[str, Any] | bytes:
        entry: Any = json.loads(data.decode("utf-8")) if isinstance(data, bytes) else data
        if not entry:
            return {}
        unit = entry.get("SYSTEMD_UNIT")
        priority = entry.get("PRIORITY")
        if (not priority) or (not unit):
            # If entry does not contain unit or priority we return it as is
            return data

        if not self.levels:
            # if the config is empty we return as is
            return data

        if _unit_match_level_glob(self.levels, unit=unit, priority=priority):
            return data

        return {}


@lru_cache(maxsize=100)
def _unit_match_level_glob(levels: tuple[tuple[str, str], ...], *, unit: str, priority: int) -> bool:
    for service_glob, log_level in levels:
        if fnmatch.fnmatch(unit, service_glob) and priority > LOG_SEVERITY_MAPPING[log_level]:
            return False
    return True


class JournalObjectHandler:
    def __init__(self, jobject: JournalObject, reader: JournalReader, pump: JournalPump) -> None:
        self.error_reported = False
        self.jobject = jobject
        self.json_objects: dict[tuple[str, int | None], bytes] = {}
        self.log = logging.getLogger(self.__class__.__name__)
        self.pump = pump
        self.reader = reader

    def process(self) -> SingleMessageReadResult:
        if self.jobject.cursor is not None and not self.reader.is_within_max_entry_age(self.jobject.entry):
            return SingleMessageReadResult(has_more=True, bytes_read=None)

        new_entry: dict[str, Any] = {}
        for key, value in self.jobject.entry.items():
            if isinstance(value, bytes):
                new_entry[key.lstrip("_")] = repr(value)  # value may be bytes in any encoding
            else:
                new_entry[key.lstrip("_")] = value

        if self.jobject.cursor is None:
            self.log.debug("No more journal entries to read")
            return SingleMessageReadResult(has_more=False, bytes_read=None)

        if self.reader.searches and not self.reader.perform_searches(self.jobject):
            return SingleMessageReadResult(has_more=True, bytes_read=None)

        if not self.pump.check_match(new_entry):
            return SingleMessageReadResult(has_more=True, bytes_read=None)

        if not self.reader.check_match(new_entry):
            return SingleMessageReadResult(has_more=True, bytes_read=None)

        # Redact secrets before other filtering for effective leak detection metrics
        if self.reader.secret_filters:
            new_entry = self._apply_secret_filters(new_entry)

        for sender in self.reader.senders.values():
            json_entry = self._get_or_generate_json(
                sender.field_filter,
                sender.unit_log_levels,
                sender.extra_field_values,
                new_entry,
            )
            if isinstance(json_entry, bytes) and json_entry:
                sender.msg_buffer.add_item(item=json_entry, cursor=self.jobject.cursor)

        max_bytes = 0
        if self.json_objects:
            max_bytes = max(len(v) for v in self.json_objects.values())
            self.reader.inc_line_stats(journal_bytes=max_bytes, journal_lines=1)

        return SingleMessageReadResult(has_more=True, bytes_read=max_bytes)

    def _get_or_generate_json(
        self,
        field_filter: FieldFilter | None,
        unit_log_levels: UnitLogLevel | None,
        extra_field_values: dict[str, Any] | None,
        data: dict[str, Any],
    ) -> bytes | dict[str, Any] | None:
        ff_name = "" if field_filter is None else field_filter.name
        cache_key = (ff_name, id(extra_field_values) if extra_field_values else None)
        if cache_key in self.json_objects:
            return self._filter_by_log_level(self.json_objects[cache_key], unit_log_levels)

        # Always set a timestamp field that gets turned into an ISO timestamp based on REALTIME_TIMESTAMP if available
        if "REALTIME_TIMESTAMP" in data:
            timestamp = datetime.datetime.fromtimestamp(data["REALTIME_TIMESTAMP"], datetime.UTC).replace(tzinfo=None)
        else:
            timestamp = datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
        data["timestamp"] = timestamp

        if extra_field_values:
            data = {**data, **extra_field_values}

        if unit_log_levels:
            filtered = self._filter_by_log_level(data, unit_log_levels)
            # filter_by_level on a dict returns a dict or {}. The assertion is never false; it exists only for mypy.
            assert isinstance(filtered, dict)
            data = filtered

        if not data:
            # This means the data has been dropped because it did not have an acceptable log level. No reason to proceed.
            return None

        if field_filter:
            data = field_filter.filter_fields(data)

        json_entry = json.dumps(data, default=default_json_serialization).encode("utf8")
        if len(json_entry) > MAX_KAFKA_MESSAGE_SIZE:
            json_entry = self._truncate_long_message(json_entry, data.get("timestamp"))

        self.json_objects[cache_key] = json_entry
        return json_entry

    def _filter_by_log_level(
        self, data: dict[str, Any] | bytes, unit_log_levels: UnitLogLevel | None
    ) -> dict[str, Any] | bytes:
        return unit_log_levels.filter_by_level(data) if unit_log_levels else data

    def _truncate_long_message(self, json_entry: bytes, timestamp: object = None) -> bytes:
        error = f"too large message {len(json_entry)} bytes vs maximum {MAX_KAFKA_MESSAGE_SIZE} bytes"
        truncated_json_entry = json_entry[:TRUNCATED_MESSAGE_PREVIEW_SIZE]
        if not self.error_reported:
            if self.pump.stats is not None:
                self.pump.stats.increase(
                    "journal.read_error",
                    tags=self.pump.make_tags(
                        {
                            "error": "too_long",
                            "reader": self.reader.name,
                        }
                    ),
                )
            self.log.warning("%s: %s ...", error, truncated_json_entry)
            self.error_reported = True
        entry: dict[str, Any] = {
            "error": error,
            "partial_data": truncated_json_entry,
        }
        if timestamp is not None:
            entry["timestamp"] = timestamp
        return json.dumps(entry, default=default_json_serialization).encode("utf8")

    def _apply_secret_filters(self, data: dict[str, Any]) -> dict[str, Any]:
        msg = data.get("MESSAGE")
        original_msg = msg
        if msg:
            for secret_filter in self.reader.secret_filters:
                msg = secret_filter["compiled_pattern"].sub(secret_filter["replacement"], msg)
        if msg != original_msg:
            if self.reader.secret_filter_metrics:
                self.reader.secret_filter_matches += 1
            data["MESSAGE"] = msg
        return data


def running_config_path(*, configured_path: str | None) -> Path | None:
    if configured_path:
        return Path(configured_path)
    runtime_directory = os.environ.get("RUNTIME_DIRECTORY")
    if runtime_directory:
        return Path(runtime_directory) / "running_config.json"
    return None


class JournalPump(ServiceDaemon, Tagged):
    _STALE_FD = object()

    def __init__(self, config_path: Path) -> None:
        Tagged.__init__(self)
        self.stats: statsd.StatsClient | None = None
        self.geoip: GeoIPProtocol | None = None
        self.match: Match | None = None
        self.poller = select.poll()
        self.readers_active_config: Any = None
        self.readers: dict[str, JournalReader] = {}
        self.stale_readers: set[JournalReader] = set()
        self.reader_by_fd: dict[int, JournalReader | object] = {}
        self.field_filters: dict[str, FieldFilter] = {}
        self.unit_log_levels: dict[str, UnitLogLevel] = {}
        self.previous_state: dict[str, Any] | None = None
        self.last_state_save_time = time.monotonic()
        ServiceDaemon.__init__(self, config_path=config_path, multi_threaded=True, log_level=logging.INFO)
        self.start_time_str = datetime.datetime.now(datetime.UTC).replace(tzinfo=None).isoformat()
        self.configure_field_filters()
        self.configure_unit_log_levels()
        self.configure_readers()
        self.poll_interval_ms = 1000

    def configure_field_filters(self) -> None:
        filters = self.config.get("field_filters", {})
        self.field_filters = {name: FieldFilter(name, config) for name, config in filters.items()}

    def configure_unit_log_levels(self) -> None:
        unit_log_levels = self.config.get("unit_log_levels", {})
        self.unit_log_levels = {name: UnitLogLevel(name, config) for name, config in unit_log_levels.items()}

    def stop_readers(self, timeout: float) -> None:
        readers = list(self.readers.values())

        # all senders are signalled before any is joined, so their shutdowns overlap
        for reader in readers:
            reader.request_stop()
            self.unregister_from_poll(reader)
            self.stale_readers.add(reader)

        # let in-flight sender batches finish before snapshotting
        deadline = time.monotonic() + timeout
        for reader in readers:
            reader.join_senders(deadline=deadline)

    def _check_sender_references(self) -> None:
        known = {
            "field_filter": self.config.get("field_filters") or {},
            "unit_log_level": self.config.get("unit_log_levels") or {},
        }
        for reader_name, reader_config in self.config.get("readers", {}).items():
            for sender_name, sender_config in reader_config.get("senders", {}).items():
                for key, names in known.items():
                    name = sender_config.get(key)
                    if name and name not in names:
                        raise ValueError(f"Sender {sender_name!r} of reader {reader_name!r} uses unknown {key} {name!r}")

    def _check_reader_settings(self) -> None:
        for reader_name, reader_config in self.config.get("readers", {}).items():
            try:
                JournalReader.parse_max_entry_age(reader_config)
                Match.from_config(reader_config)
            except ValueError as ex:
                raise ValueError(f"Reader {reader_name!r}: {ex}") from ex

    def configure_readers(self) -> None:
        new_config = self.config.get("readers", {})
        # A missing setting and an empty one mean the same, so switching between them needs no rebuild
        reader_settings = {key: self.config[key] for key in READER_SETTINGS if self.config.get(key) not in (None, {})}
        reader_inputs = copy.deepcopy({"readers": new_config, **reader_settings})
        if self.readers_active_config == reader_inputs:
            # Nothing readers are built from has changed, no reconfig required. Readers take the GeoIP
            # database without a rebuild, as it is reopened on every reload and may have moved or changed.
            for reader in self.readers.values():
                reader.geoip = self.geoip
            return

        # replace old readers with new ones
        self.stop_readers(timeout=SENDER_STOP_TIMEOUT)

        live_reader_states = {name: reader.get_state() for name, reader in self.readers.items()}

        self.readers = {}
        file_reader_states: dict[str, dict[str, Any]] = self.load_state().get("readers", {})

        # Readers get their own copy so nothing they do can alter the loaded config
        for reader_name, reader_config in copy.deepcopy(new_config).items():
            reader_state: dict[str, Any]
            # Prefer the live in-memory position over the periodically saved state file
            if reader_name in live_reader_states:
                reader_state, state_source = live_reader_states[reader_name], "live state"
            else:
                reader_state, state_source = file_reader_states.get(reader_name, {}), "state file"

            configured_senders = reader_config.get("senders", {})
            sender_states: dict[str, Any] = reader_state.get("senders", {})
            sender_cursors = [
                (sender_name, sender["sent"]["cursor"])
                for sender_name, sender in sorted(sender_states.items())
                if sender_name in configured_senders
            ]
            choice = pick_resume_cursor(
                sender_cursors, reader_state.get("cursor"), reader_name=reader_name, state_source=state_source
            )
            for warning in choice.warnings:
                self.log.warning("%s", warning)
            resume_cursor = choice.cursor
            self.log.info(
                "Reader %r resuming from cursor position: %r (%s); sender cursors considered: %r",
                reader_name,
                resume_cursor,
                choice.reason,
                dict(sender_cursors),
            )

            initial_position = reader_config.get("initial_position")
            reader = JournalReader(
                name=reader_name,
                config=reader_config,
                field_filters=self.field_filters,
                unit_log_levels=self.unit_log_levels,
                geoip=self.geoip,
                stats=self.stats,
                msg_buffer_max_length=self.config.get("msg_buffer_max_length", 50000),
                msg_buffer_max_bytes=self.config.get("msg_buffer_max_bytes", _5_MB),
                seek_to=resume_cursor,
                initial_position=initial_position,
                tags=self.make_tags(),
                searches=reader_config.get("searches", {}),
            )
            self.readers[reader_name] = reader

        self.readers_active_config = reader_inputs

    def write_running_config(self) -> None:
        if not self.config.get("write_running_config"):
            if self.config.get("json_running_config_path"):
                self.log.warning(
                    "json_running_config_path is set but write_running_config is not true. Not writing running config."
                )
            return
        running_config = running_config_path(configured_path=self.config.get("json_running_config_path"))
        if running_config is None:
            self.log.warning(
                "write_running_config is set but json_running_config_path is unset and RUNTIME_DIRECTORY is unset. "
                "Not writing running config."
            )
            return
        try:
            running_config.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with atomic_replace_file(running_config, mode=0o600) as fp:
                json.dump(self.config, fp, indent=4, sort_keys=True)
        except Exception:  # pylint: disable=broad-except
            self.log.exception("Writing running config to %r failed", running_config)

    def handle_new_config(self) -> None:
        """Called by ServiceDaemon when config has changed"""
        # Checked before anything is replaced, so that a rejected config leaves the running setup alone
        self._check_sender_references()
        self._check_reader_settings()
        # Also a check: parsed now, but only applied once the rest of the reload has succeeded
        try:
            new_match = Match.from_config(self.config)
        except ValueError as ex:
            raise ValueError(f"Top level: {ex}") from ex
        stats = self.config.get("statsd") or {}
        self.stats = statsd.StatsClient(
            host=stats.get("host"), port=stats.get("port"), tags=stats.get("tags"), prefix=stats.get("prefix", "")
        )
        self.replace_tags(self.config.get("tags", {}))
        geoip_db_path = self.config.get("geoip_database")
        if geoip_db_path:
            self.log.info("Loading GeoIP data from %r", geoip_db_path)
            GeoIPReader: type[GeoIPProtocol]
            try:
                from geoip2.database import Reader as GeoIPReader  # pylint: disable=import-outside-toplevel
            except ImportError as ex:
                raise ValueError("geoip_database configured but geoip2 module not available") from ex
            self.geoip = GeoIPReader(geoip_db_path)
        else:
            self.geoip = None

        self.configure_field_filters()
        self.configure_unit_log_levels()
        self.configure_readers()
        self.match = new_match
        self.write_running_config()

    def shutdown(self) -> None:
        self.stop_readers(timeout=SENDER_STOP_TIMEOUT)

        try:
            self.save_state()
        except Exception:  # pylint: disable=broad-except
            self.log.exception("Saving state at shutdown failed")

    def cleanup(self) -> None:
        self.shutdown()
        self._close_stale_readers()

    def load_state(self) -> dict[str, Any]:
        file_path = self.get_state_file_path()
        if not file_path:
            return {}

        try:
            with file_path.open(encoding="utf-8") as fp:
                return json.load(fp)
        except FileNotFoundError:
            return {}

    def check_match(self, entry: Mapping[str, Any]) -> bool:
        return self.match is None or self.match.check(entry)

    def read_single_message(self, reader: JournalReader) -> SingleMessageReadResult:
        try:
            jobject: JournalObject | None = reader.read_next()
            if jobject is None or jobject.entry is None:
                return SingleMessageReadResult(has_more=False, bytes_read=None)

            return JournalObjectHandler(jobject, reader, self).process()
        except Exception as ex:  # pylint: disable=broad-except
            self.log.exception("Unexpected exception while handling entry for %s", reader.name)
            if self.stats is not None:
                self.stats.unexpected_exception(ex=ex, where="mainloop", tags=self.make_tags({"app": "journalpump"}))
            time.sleep(0.5)
            return SingleMessageReadResult(has_more=False, bytes_read=None)

    def read_messages(self, reader: JournalReader, hits: dict[str, int], chunk_size: int) -> MessagesReadResult:
        lines = 0

        exhausted = False

        limit_bytes = reader.get_write_limit_bytes()
        limit_count = reader.get_write_limit_message_count()

        for _ in range(chunk_size):
            if limit_bytes <= 0:
                return MessagesReadResult(exhausted=False, lines_read=lines)

            if limit_count <= 0:
                return MessagesReadResult(exhausted=False, lines_read=lines)

            has_more, bytes_read = self.read_single_message(reader)

            if bytes_read is not None:
                limit_bytes -= bytes_read
                limit_count -= 1

            if not has_more:
                exhausted = True
                break

            lines += 1

        for search in reader.searches:
            hits[search["name"]] = int(search.get("hits", 0))

        return MessagesReadResult(exhausted=exhausted, lines_read=lines)

    def get_state_file_path(self) -> Path | None:
        path = self.config.get("json_state_file_path")
        if not path:
            return None
        return Path(path)

    def save_state(self) -> None:
        state_file_path = self.get_state_file_path()
        if not state_file_path:
            return

        reader_state = {name: reader.get_state() for name, reader in self.readers.items()}
        state_to_save = {
            "readers": reader_state,
            "start_time": self.start_time_str,
        }

        if state_to_save != self.previous_state:
            with atomic_replace_file(state_file_path) as fp:
                json.dump(state_to_save, fp, indent=4, sort_keys=True)
                self.previous_state = state_to_save
                self.log.debug("Wrote state file: %r", state_to_save)

    def _close_stale_readers(self) -> None:
        while self.stale_readers:
            reader = self.stale_readers.pop()
            self.unregister_from_poll(reader)
            # closing reader invalidates fileno, so reader should be first
            # unregistered before closing
            reader.close()

    def register_for_poll(self, reader: JournalReader) -> bool:
        fd = reader.fileno()
        # fd in this case is anonymous inotify node
        if fd is not None and fd not in self.reader_by_fd:
            self.log.info("Registered reader %r with fd %r", reader.name, fd)
            self.poller.register(fd)
            self.reader_by_fd[fd] = reader
            return True

        return False

    def unregister_from_poll(self, reader: JournalReader) -> None:
        fd = reader.fileno()
        # An unregistered fd keeps its key until the run loop drops the stale
        # marker, so key presence would also match fds already out of the poller.
        if fd is not None and self.reader_by_fd.get(fd) is reader:
            self.poller.unregister(fd)
            self.reader_by_fd[fd] = self._STALE_FD
            self.log.info("Unregistered reader %r with fd %r", reader.name, fd)

    def refresh_gauges(self) -> None:
        if self.stats:
            for reader in self.readers.values():
                for metric, (value, tags) in reader.persistent_gauges.items():
                    # We don't resend zeros as 'no errors' is not interesting.
                    if value:
                        self.stats.gauge(metric=metric, value=value, tags=tags)

    def run(self) -> int | None:  # pylint: disable=too-many-statements
        last_stats_time = 0.0
        poll_timeout_ms = 0.0
        buffered_events: dict[JournalReader, int] = {}
        hits: dict[str, int] = {}

        while self.running:
            self.reload_if_requested()
            self._close_stale_readers()

            self.log.debug("Waiting for %dms", poll_timeout_ms)
            results = self.poller.poll(poll_timeout_ms)
            iteration_start_time = time.monotonic()

            lines = 0
            # We keep valid events in case reader is busy with processing
            # previous batch and not ready to act on new one

            for fd, _ in results:
                reader = self.reader_by_fd.get(fd)
                if reader is self._STALE_FD:
                    continue

                if not isinstance(reader, JournalReader):
                    self.log.error("Could not find reader with fd %r", fd)
                    continue

                if reader.journald_reader is None:
                    continue

                # Call to process clears state, consecutive calls won't return same value
                process_evt = reader.journald_reader.process()
                # Can be either 0 - journal.NOP, 1 - journal.APPEND or 2 - journal.INVALIDATE
                current_evt = buffered_events.get(reader, journal.NOP)
                buffered_events[reader] = max(current_evt, process_evt)

            # Remove stale reader, it should happen after we processed
            # batch of events received from poll, because we could
            # have received stale fds
            for key, value in list(self.reader_by_fd.items()):
                if value is self._STALE_FD:
                    del self.reader_by_fd[key]

            for reader, event in list(buffered_events.items()):
                if not reader.is_ready:
                    continue

                # Read messages up to set reader limit
                exhausted = False
                if event in [journal.APPEND, journal.INVALIDATE]:
                    exhausted, line_count = self.read_messages(reader, hits, chunk_size=CHUNK_SIZE)
                    lines += line_count

                if event == journal.INVALIDATE:
                    self.unregister_from_poll(reader)
                    # If file was deleted we could lose some unread messages here
                    # but if we are so behind that we reading tail file, we probably
                    # will never catch up and we want to avoid holding descriptors to
                    # deleted files
                    reader.invalidate()

                # Only delete set event when we know that all messages were drained
                if exhausted:
                    buffered_events.pop(reader)

            for reader in self.readers.values():
                reader.update_status()
                if self.register_for_poll(reader):
                    # Check if there is something to read in newly created reader
                    buffered_events[reader] = journal.APPEND

                if reader.secret_filter_metrics:
                    reader.report_secret_filter_metrics()
                reader.report_skipped_old_entries()

            if hits and time.monotonic() - last_stats_time > 60.0:
                self.log.info("search hits stats: %s", hits)
                last_stats_time = time.monotonic()
                hits = {}

            now = time.monotonic()
            if now - self.last_state_save_time > 10.0:
                self.save_state()
                self.last_state_save_time = now
                self.refresh_gauges()

            if not lines:
                for reader in self.readers.values():
                    # Refresh readers so they can send their buffered stats out
                    reader.inc_line_stats(journal_bytes=0, journal_lines=0)

                self.log.debug("No new journal lines received")

            self.ping_watchdog()
            poll_timeout_ms = max(
                0,
                self.poll_interval_ms - (time.monotonic() - iteration_start_time) * 1000,
            )

        return None
