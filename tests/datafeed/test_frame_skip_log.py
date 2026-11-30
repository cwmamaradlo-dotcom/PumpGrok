"""Skipped live frames log the error text and a short traceback, rate-limited."""

from __future__ import annotations

import logging

import pytest

from pumpgrok.datafeed.feed_loop import _SKIP_LOG, note_frame_skip


def _boom() -> RuntimeError:
    try:
        raise RuntimeError("live-data paper root has no dead-letter sink for trade")
    except RuntimeError as exc:
        return exc


def test_skipped_frame_logs_the_message_and_a_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    _SKIP_LOG.counts.clear()
    exc = _boom()
    with caplog.at_level(logging.WARNING):
        note_frame_skip("logs", exc)
    assert any("dead-letter sink for trade" in record.message for record in caplog.records)
    assert any("RuntimeError" in record.message for record in caplog.records)
    assert any("test_frame_skip_log.py" in record.message for record in caplog.records)
    caplog.clear()
    note_frame_skip("logs", exc)
    assert caplog.records == []
    assert _SKIP_LOG.counts["logs"] == 2
