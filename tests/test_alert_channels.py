from __future__ import annotations

import asyncio
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from alerts.channels import (
    DeliveryResult,
    EmailChannel,
    NotificationChannel,
    SlackChannel,
    StreamlitChannel,
    build_configured_channels,
)
from alerts.db import (
    deserialize_json_array,
    deserialize_json_object,
    ensure_alert_tables,
    insert_pending_alert,
    record_delivery_error,
    record_delivery_success,
)
from alerts.dispatch import AlertDispatcher
from alerts.models import AlertEvent, AlertRule, FiredAlert


def _setup_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE managers (manager_id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
    conn.execute("INSERT INTO managers(manager_id, name) VALUES (1, 'Elliott')")
    ensure_alert_tables(conn)
    return conn


def _build_rule(*, channels: list[str]) -> AlertRule:
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    return AlertRule(
        rule_id=1,
        name="Important alert",
        description=None,
        event_type="new_filing",
        condition_json={},
        channels=channels,
        enabled=True,
        manager_id=1,
        created_by="test",
        created_at=timestamp,
        updated_at=timestamp,
    )


class _StaticChannel(NotificationChannel):
    def __init__(self, result: DeliveryResult) -> None:
        self.channel_name = result.channel
        self._result = result

    async def deliver(self, alert: FiredAlert) -> DeliveryResult:
        _ = alert
        return self._result


@pytest.mark.asyncio
async def test_streamlit_channel_always_succeeds():
    result = await StreamlitChannel().deliver(
        FiredAlert(
            rule=_build_rule(channels=["streamlit"]),
            event=AlertEvent(event_type="new_filing", manager_id=1, payload={"type": "13F-HR"}),
            channels=["streamlit"],
        )
    )

    assert result == DeliveryResult(channel="streamlit", success=True)


@pytest.mark.asyncio
async def test_email_channel_smtp_delivery(monkeypatch):
    captured: dict[str, object] = {}

    def fake_send(message, **kwargs):
        captured["subject"] = message["Subject"]
        captured["to"] = message["To"]
        captured["kwargs"] = kwargs

    monkeypatch.setattr("alerts.channels._send_via_smtp", fake_send)

    channel = EmailChannel(
        sender="alerts@example.com",
        recipients=["ops@example.com"],
        smtp_host="smtp.example.com",
    )
    result = await channel.deliver(
        FiredAlert(
            rule=_build_rule(channels=["email"]),
            event=AlertEvent(
                event_type="new_filing",
                manager_id=1,
                payload={"type": "13F-HR", "manager_name": "Elliott"},
            ),
            channels=["email"],
        )
    )

    assert result.success is True
    assert captured["subject"] == "Important alert"
    assert captured["to"] == "ops@example.com"
    assert captured["kwargs"] == {
        "host": "smtp.example.com",
        "port": 587,
        "username": None,
        "password": None,
        "use_tls": True,
        "timeout_seconds": 10.0,
    }


@pytest.mark.asyncio
async def test_email_channel_skips_when_unconfigured():
    channel = EmailChannel(sender="", recipients=[])
    result = await channel.deliver(
        FiredAlert(
            rule=_build_rule(channels=["email"]),
            event=AlertEvent(event_type="new_filing", manager_id=1, payload={"type": "13F-HR"}),
            channels=["email"],
        )
    )

    assert result.success is True
    assert result.skipped is True
    assert "ALERT_EMAIL_FROM" in (result.error_message or "")


@pytest.mark.asyncio
async def test_dispatch_to_unconfigured_email_records_skipped_outcome(tmp_path):
    conn = _setup_db(tmp_path / "skipped.db")
    sends: list[str] = []

    class CountingEmail(EmailChannel):
        async def deliver(self, alert):
            result = await super().deliver(alert)
            if not result.skipped:
                sends.append("email")
            return result

    def fired() -> FiredAlert:
        return FiredAlert(
            rule=_build_rule(channels=["email", "slack"]),
            event=AlertEvent(event_type="new_filing", manager_id=1, payload={"filing_id": 7}),
            channels=["email", "slack"],
        )

    dispatcher = AlertDispatcher(conn, {"email": CountingEmail(sender="", recipients=[])})
    try:
        alert_id = await dispatcher.dispatch_single(fired())
        # Simulate a claim whose outcome was never recorded (crash after claiming).
        conn.execute(
            "INSERT INTO alert_delivery_attempts(alert_id, channel) VALUES (?, 'slack')",
            (alert_id,),
        )
        conn.commit()
        row = conn.execute(
            "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = ?",
            (alert_id,),
        ).fetchone()
        errors = deserialize_json_object(row[1])
        assert deserialize_json_array(row[0]) == []
        assert errors["email"].startswith("skipped: ")
        assert "ALERT_EMAIL_FROM" in errors["email"]
        # The unknown claim stores no outcome, so it stays distinguishable from skipped.
        assert "slack" not in errors

        from api.alerts import _channel_outcomes

        assert _channel_outcomes([], errors, ["email", "slack"]) == {
            "email": "skipped",
            "slack": "unknown",
        }

        # Re-dispatching the skipped claim makes zero external channel calls.
        class ExplodingChannel(NotificationChannel):
            channel_name = "email"

            async def deliver(self, alert):
                sends.append("retry")
                raise AssertionError("claimed channel must not be re-sent")

        retry = AlertDispatcher(conn, {"email": ExplodingChannel()})
        assert await retry.dispatch_single(fired()) == alert_id
        assert sends == []
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_slack_channel_posts_blocks(monkeypatch):
    calls: list[tuple[str, dict[str, object]]] = []

    class FakeResponse:
        status_code = 200

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            _ = (args, kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            _ = (exc_type, exc, tb)

        async def post(self, url, json):
            calls.append((url, json))
            return FakeResponse()

    monkeypatch.setattr("alerts.channels.httpx.AsyncClient", FakeAsyncClient)

    channel = SlackChannel(webhook_url="https://hooks.slack.test/services/abc")
    result = await channel.deliver(
        FiredAlert(
            rule=_build_rule(channels=["slack"]),
            event=AlertEvent(
                event_type="new_filing",
                manager_id=1,
                payload={"type": "13F-HR", "manager_name": "Elliott"},
            ),
            channels=["slack"],
        )
    )

    assert result.success is True
    assert calls[0][0] == "https://hooks.slack.test/services/abc"
    assert "blocks" in calls[0][1]


def _fired_slack(*, filing_id: int = 7) -> FiredAlert:
    return FiredAlert(
        rule=_build_rule(channels=["slack"]),
        event=AlertEvent(
            event_type="new_filing",
            manager_id=1,
            payload={"filing_id": filing_id, "type": "13F-HR"},
        ),
        channels=["slack"],
    )


def _install_recording_slack_client(
    monkeypatch: pytest.MonkeyPatch,
    handler,
) -> tuple[SlackChannel, list[httpx.Request]]:
    posts: list[httpx.Request] = []
    real_async_client = httpx.AsyncClient

    def transport_handler(request: httpx.Request) -> httpx.Response:
        posts.append(request)
        return handler(len(posts), request)

    transport = httpx.MockTransport(transport_handler)
    monkeypatch.setattr(
        "alerts.channels.httpx.AsyncClient",
        lambda *args, **kwargs: real_async_client(*args, transport=transport, **kwargs),
    )
    channel = SlackChannel(
        webhook_url="https://hooks.slack.test/services/abc",
        min_interval_seconds=0.0,
    )
    return channel, posts


async def _assert_slack_replay_single_post(
    conn: sqlite3.Connection,
    dispatcher: AlertDispatcher,
    posts: list[httpx.Request],
    fired: FiredAlert,
    *,
    expect_delivered: bool,
    expected_error_substring: str | None = None,
) -> int:
    from api.alerts import _channel_outcomes

    alert_id = await dispatcher.dispatch_single(fired)
    assert await dispatcher.dispatch_single(fired) == alert_id
    assert len(posts) == 1
    assert posts[0].method == "POST"
    claim_count = conn.execute(
        "SELECT COUNT(*) FROM alert_delivery_attempts WHERE alert_id = ? AND channel = 'slack'",
        (alert_id,),
    ).fetchone()[0]
    assert claim_count == 1
    row = conn.execute(
        "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = ?",
        (alert_id,),
    ).fetchone()
    delivered = deserialize_json_array(row[0])
    errors = deserialize_json_object(row[1])
    if expect_delivered:
        assert delivered == ["slack"]
        assert "slack" not in errors
        assert _channel_outcomes(delivered, errors, ["slack"])["slack"] == "delivered"
    else:
        assert "slack" not in delivered
        assert "slack" in errors
        if expected_error_substring is not None:
            assert expected_error_substring in errors["slack"]
        assert _channel_outcomes(delivered, errors, ["slack"])["slack"] == "error"
    return alert_id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "expected_error"),
    [
        pytest.param("read_timeout", "read timed out", id="read-timeout"),
        pytest.param("write_timeout", "write timed out", id="write-timeout"),
        pytest.param("disconnect", "connection reset by peer", id="disconnect"),
        pytest.param(500, "HTTP 500", id="http-500"),
        pytest.param(502, "HTTP 502", id="http-502"),
        pytest.param(503, "HTTP 503", id="http-503"),
        pytest.param(504, "HTTP 504", id="http-504"),
    ],
)
async def test_slack_ambiguous_failures_single_post_through_dispatcher(
    tmp_path, monkeypatch, failure, expected_error
):
    conn = _setup_db(tmp_path / "slack-single-post.db")

    def handler(attempt: int, request: httpx.Request) -> httpx.Response:
        if attempt > 1:
            return httpx.Response(200, request=request)
        if failure == "read_timeout":
            raise httpx.ReadTimeout("read timed out", request=request)
        if failure == "write_timeout":
            raise httpx.WriteTimeout("write timed out", request=request)
        if failure == "disconnect":
            raise httpx.RemoteProtocolError("connection reset by peer", request=request)
        if isinstance(failure, int):
            return httpx.Response(failure, request=request)
        raise AssertionError(f"unexpected failure fixture: {failure}")

    channel, posts = _install_recording_slack_client(monkeypatch, handler)
    dispatcher = AlertDispatcher(conn, {"slack": channel})
    try:
        await _assert_slack_replay_single_post(
            conn,
            dispatcher,
            posts,
            _fired_slack(),
            expect_delivered=False,
            expected_error_substring=expected_error,
        )
    finally:
        conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "expected_error"),
    [
        pytest.param("connection_error", "connection refused", id="connection-error"),
        pytest.param(429, "HTTP 429", id="http-429"),
    ],
)
async def test_slack_transport_errors_single_post_through_dispatcher(
    tmp_path, monkeypatch, failure, expected_error
):
    conn = _setup_db(tmp_path / "slack-transport.db")

    def handler(attempt: int, request: httpx.Request) -> httpx.Response:
        if attempt > 1:
            return httpx.Response(200, request=request)
        if failure == "connection_error":
            raise httpx.ConnectError("connection refused", request=request)
        if failure == 429:
            return httpx.Response(429, request=request)
        raise AssertionError(f"unexpected failure fixture: {failure}")

    channel, posts = _install_recording_slack_client(monkeypatch, handler)
    dispatcher = AlertDispatcher(conn, {"slack": channel})
    try:
        await _assert_slack_replay_single_post(
            conn,
            dispatcher,
            posts,
            _fired_slack(),
            expect_delivered=False,
            expected_error_substring=expected_error,
        )
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_slack_success_single_post_through_dispatcher(tmp_path, monkeypatch):
    conn = _setup_db(tmp_path / "slack-success.db")
    channel, posts = _install_recording_slack_client(
        monkeypatch, lambda attempt, request: httpx.Response(200, request=request)
    )
    dispatcher = AlertDispatcher(conn, {"slack": channel})
    try:
        await _assert_slack_replay_single_post(
            conn, dispatcher, posts, _fired_slack(), expect_delivered=True
        )
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_slack_different_filing_gets_separate_attempt(tmp_path, monkeypatch):
    conn = _setup_db(tmp_path / "slack-filings.db")

    def handler(attempt: int, request: httpx.Request) -> httpx.Response:
        if attempt == 1:
            return httpx.Response(500, request=request)
        return httpx.Response(200, request=request)

    channel, posts = _install_recording_slack_client(monkeypatch, handler)
    dispatcher = AlertDispatcher(conn, {"slack": channel})
    try:
        first_id = await dispatcher.dispatch_single(_fired_slack(filing_id=7))
        second_id = await dispatcher.dispatch_single(_fired_slack(filing_id=8))
        assert first_id != second_id
        # Replaying both filings must not trigger additional Slack POSTs.
        assert await dispatcher.dispatch_single(_fired_slack(filing_id=7)) == first_id
        assert await dispatcher.dispatch_single(_fired_slack(filing_id=8)) == second_id
        assert len(posts) == 2

        from api.alerts import _channel_outcomes

        for alert_id, delivered in ((first_id, False), (second_id, True)):
            assert conn.execute(
                "SELECT COUNT(*) FROM alert_delivery_attempts "
                "WHERE alert_id = ? AND channel = 'slack'",
                (alert_id,),
            ).fetchone() == (1,)
            row = conn.execute(
                "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = ?",
                (alert_id,),
            ).fetchone()
            channels = deserialize_json_array(row[0])
            errors = deserialize_json_object(row[1])
            outcome = _channel_outcomes(channels, errors, ["slack"])["slack"]
            if delivered:
                assert channels == ["slack"]
                assert "slack" not in errors
                assert outcome == "delivered"
            else:
                assert "slack" not in channels
                assert "HTTP 500" in errors["slack"]
                assert outcome == "error"
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_dispatcher_records_successes_and_failures(tmp_path):
    conn = _setup_db(tmp_path / "alerts.db")
    try:
        dispatcher = AlertDispatcher(
            conn,
            {
                "streamlit": _StaticChannel(DeliveryResult("streamlit", success=True)),
                "slack": _StaticChannel(
                    DeliveryResult("slack", success=False, error_message="HTTP 500")
                ),
                "email": _StaticChannel(DeliveryResult("email", success=True, skipped=True)),
            },
        )
        fired = FiredAlert(
            rule=_build_rule(channels=["streamlit", "slack", "email"]),
            event=AlertEvent(
                event_type="new_filing",
                manager_id=1,
                payload={"type": "13F-HR", "manager_name": "Elliott"},
            ),
            channels=["streamlit", "slack", "email"],
        )

        alert_id = await dispatcher.dispatch_single(fired)
        row = conn.execute(
            "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = ?",
            (alert_id,),
        ).fetchone()
    finally:
        conn.close()

    assert deserialize_json_array(row[0]) == ["streamlit"]
    assert deserialize_json_object(row[1]) == {
        "slack": "HTTP 500",
        "email": "skipped: channel skipped delivery",
    }


def test_build_configured_channels_reads_env(monkeypatch):
    monkeypatch.setenv("ALERT_EMAIL_FROM", "alerts@example.com")
    monkeypatch.setenv("ALERT_EMAIL_TO", "ops@example.com")
    monkeypatch.setenv("SMTP_HOST", "smtp.example.com")
    monkeypatch.setenv("ALERT_SLACK_WEBHOOK_URL", "https://hooks.slack.test/services/abc")

    channels = build_configured_channels()

    assert sorted(channels) == ["email", "slack", "streamlit"]
    assert isinstance(channels["email"], EmailChannel)
    assert isinstance(channels["slack"], SlackChannel)
    assert isinstance(channels["streamlit"], StreamlitChannel)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["claim", "outcome", "accepted-outcome", "channel"])
async def test_dispatch_retry_preserves_durable_claim(tmp_path, failure):
    path = tmp_path / "outbox.db"
    setup = _setup_db(path)
    setup.close()
    sends = []

    class FailingConnection(sqlite3.Connection):
        armed = False

        def commit(self):
            if self.armed:
                self.armed = False
                if failure == "accepted-outcome":
                    super().commit()
                raise RuntimeError("injected commit failure")
            super().commit()

    conn = sqlite3.connect(path, factory=FailingConnection)

    class ExternalChannel(NotificationChannel):
        channel_name = "email"

        async def deliver(self, alert):
            with sqlite3.connect(path) as reader:
                assert reader.execute("SELECT COUNT(*) FROM alert_history").fetchone() == (1,)
                assert reader.execute(
                    "SELECT COUNT(*) FROM alert_delivery_attempts"
                ).fetchone() == (1,)
            sends.append(alert.event.payload["filing_id"])
            if failure == "channel":
                raise RuntimeError("injected channel failure")
            conn.armed = True
            return DeliveryResult("email", success=True)

    def fired():
        # Rebuilding the event changes occurred_at but preserves filing identity.
        return FiredAlert(
            rule=_build_rule(channels=["email"]),
            event=AlertEvent(event_type="new_filing", manager_id=1, payload={"filing_id": 42}),
            channels=["email"],
        )

    dispatcher = AlertDispatcher(conn, {"email": ExternalChannel()})
    if failure == "claim":
        from alerts.db import insert_pending_alert

        insert_pending_alert(conn, fired())
        # Arm specifically at the attempt insert, before any external call.
        conn.set_trace_callback(
            lambda sql: (
                setattr(conn, "armed", True)
                if sql.startswith("INSERT INTO alert_delivery_attempts")
                else None
            )
        )
    try:
        with pytest.raises(RuntimeError, match="injected"):
            await dispatcher.dispatch_single(fired())
        conn.rollback()
    finally:
        conn.close()
    assert sends == ([] if failure == "claim" else [42])

    class RetryChannel(NotificationChannel):
        channel_name = "email"

        async def deliver(self, alert):
            sends.append(alert.event.payload["filing_id"])
            return DeliveryResult("email", success=True)

    with sqlite3.connect(path) as retry:
        dispatcher = AlertDispatcher(retry, {"email": RetryChannel()})
        first_id = await dispatcher.dispatch_single(fired())
        assert await dispatcher.dispatch_single(fired()) == first_id
        assert retry.execute("SELECT COUNT(*) FROM alert_history").fetchone() == (1,)
    assert sends == [42]


class _InterleavingSqliteConnection(sqlite3.Connection):
    """Pause right before UPDATE alert_history so another connection commits first."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._before_history_update = None

    def arm_before_history_update(self, hook) -> None:
        self._before_history_update = hook

    def execute(self, sql, parameters=()):
        if self._before_history_update is not None and "update alert_history" in " ".join(
            sql.lower().split()
        ):
            hook = self._before_history_update
            self._before_history_update = None
            hook()
        return super().execute(sql, parameters)


def _run_interleaved_sqlite_dispatch(
    db_path: Path,
    *,
    fired_factory,
    email_result: DeliveryResult,
    slack_result: DeliveryResult,
    first_to_commit: str,
) -> tuple[int, int, list[str], bool]:
    email_claimed = threading.Event()
    slack_claimed = threading.Event()
    release_first_writer = threading.Event()
    first_writer_committed = threading.Event()
    hook_fired = threading.Event()
    sends: list[str] = []
    sends_lock = threading.Lock()

    def trigger_first_writer() -> None:
        hook_fired.set()
        release_first_writer.set()
        assert first_writer_committed.wait(timeout=5.0), "first writer did not commit in time"

    def run_worker(role: str) -> int:
        conn = sqlite3.connect(db_path, factory=_InterleavingSqliteConnection)
        try:
            if role == "slack":
                assert email_claimed.wait(timeout=5.0), "email worker did not claim in time"

            class _CoordinatedChannel(NotificationChannel):
                def __init__(self, name: str, result: DeliveryResult) -> None:
                    self.channel_name = name
                    self._result = result

                async def deliver(self, alert: FiredAlert) -> DeliveryResult:
                    _ = alert
                    with sends_lock:
                        sends.append(self.channel_name)
                    if self.channel_name == "email":
                        email_claimed.set()
                        assert slack_claimed.wait(timeout=5.0), "slack worker did not claim in time"
                    else:
                        slack_claimed.set()

                    if self.channel_name == first_to_commit:
                        assert release_first_writer.wait(
                            timeout=5.0
                        ), "second writer never reached alert_history UPDATE"
                    else:
                        conn.arm_before_history_update(trigger_first_writer)
                    return self._result

            class _UnexpectedChannel(NotificationChannel):
                def __init__(self, name: str) -> None:
                    self.channel_name = name

                async def deliver(self, alert: FiredAlert) -> DeliveryResult:
                    _ = alert
                    raise AssertionError(
                        f"{role} worker unexpectedly delivered {self.channel_name}"
                    )

            if role == "email":
                channels = {
                    "email": _CoordinatedChannel("email", email_result),
                    "slack": _UnexpectedChannel("slack"),
                }
            else:
                channels = {
                    "email": _UnexpectedChannel("email"),
                    "slack": _CoordinatedChannel("slack", slack_result),
                }

            dispatcher = AlertDispatcher(conn, channels)
            return asyncio.run(dispatcher.dispatch_single(fired_factory()))
        finally:
            conn.close()
            if role == "email":
                email_claimed.set()
            else:
                slack_claimed.set()
            if role == first_to_commit:
                first_writer_committed.set()
            else:
                release_first_writer.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_email = pool.submit(run_worker, "email")
        fut_slack = pool.submit(run_worker, "slack")
        alert_id_email = fut_email.result(timeout=10.0)
        alert_id_slack = fut_slack.result(timeout=10.0)

    return alert_id_email, alert_id_slack, sends, hook_fired.is_set()


@pytest.mark.parametrize("second_outcome", ["error", "skipped"])
@pytest.mark.parametrize("first_to_commit", ["email", "slack"])
def test_concurrent_two_connection_interleaving_preserves_both_outcomes(
    tmp_path, second_outcome, first_to_commit
):
    from api.alerts import _channel_outcomes

    db_path = tmp_path / f"interleaved-{second_outcome}-{first_to_commit}.db"
    setup = _setup_db(db_path)
    setup.close()

    def fired() -> FiredAlert:
        return FiredAlert(
            rule=_build_rule(channels=["email", "slack"]),
            event=AlertEvent(
                event_type="new_filing",
                manager_id=1,
                payload={"filing_id": 77, "type": "13F-HR"},
            ),
            channels=["email", "slack"],
        )

    slack_result = (
        DeliveryResult("slack", success=False, error_message="Slack timeout")
        if second_outcome == "error"
        else DeliveryResult("slack", success=True, skipped=True, error_message="webhook unset")
    )

    alert_id_email, alert_id_slack, sends, hook_fired = _run_interleaved_sqlite_dispatch(
        db_path,
        fired_factory=fired,
        email_result=DeliveryResult("email", success=True),
        slack_result=slack_result,
        first_to_commit=first_to_commit,
    )

    assert hook_fired is True
    assert alert_id_email == alert_id_slack
    assert sorted(sends) == ["email", "slack"]

    with sqlite3.connect(db_path) as reader:
        row = reader.execute(
            "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = ?",
            (alert_id_email,),
        ).fetchone()
        assert row is not None
        delivered = deserialize_json_array(row[0])
        errors = deserialize_json_object(row[1])
        claims = [
            claim_row[0]
            for claim_row in reader.execute(
                "SELECT channel FROM alert_delivery_attempts "
                "WHERE alert_id = ? ORDER BY channel",
                (alert_id_email,),
            ).fetchall()
        ]

    assert delivered == ["email"]
    expected_error = "Slack timeout" if second_outcome == "error" else "skipped: webhook unset"
    assert errors == {"slack": expected_error}
    assert claims == ["email", "slack"]
    assert _channel_outcomes(delivered, errors, claims) == {
        "email": "delivered",
        "slack": second_outcome,
    }

    class _ExplodingChannel(NotificationChannel):
        def __init__(self, name: str) -> None:
            self.channel_name = name

        async def deliver(self, alert: FiredAlert) -> DeliveryResult:
            _ = alert
            raise AssertionError(f"replay must not re-send {self.channel_name}")

    with sqlite3.connect(db_path) as replay_conn:
        replay_dispatcher = AlertDispatcher(
            replay_conn,
            {"email": _ExplodingChannel("email"), "slack": _ExplodingChannel("slack")},
        )
        assert asyncio.run(replay_dispatcher.dispatch_single(fired())) == alert_id_email


@pytest.mark.parametrize(
    ("case", "email_result", "slack_result", "expected_delivered", "expected_errors"),
    [
        pytest.param(
            "both-success",
            DeliveryResult("email", success=True),
            DeliveryResult("slack", success=True),
            {"email", "slack"},
            {},
            id="both-success",
        ),
        pytest.param(
            "skipped-and-error",
            DeliveryResult("email", success=True, skipped=True, error_message="SMTP unset"),
            DeliveryResult("slack", success=False, error_message="HTTP 503"),
            set(),
            {"email": "skipped: SMTP unset", "slack": "HTTP 503"},
            id="skipped-and-error",
        ),
    ],
)
def test_concurrent_same_column_interleaving_preserves_both_channels(
    tmp_path, case, email_result, slack_result, expected_delivered, expected_errors
):
    db_path = tmp_path / f"same-column-{case}.db"
    setup = _setup_db(db_path)
    setup.close()

    def fired() -> FiredAlert:
        return FiredAlert(
            rule=_build_rule(channels=["email", "slack"]),
            event=AlertEvent(
                event_type="new_filing",
                manager_id=1,
                payload={"filing_id": 78, "type": "13F-HR"},
            ),
            channels=["email", "slack"],
        )

    alert_id_email, alert_id_slack, sends, hook_fired = _run_interleaved_sqlite_dispatch(
        db_path,
        fired_factory=fired,
        email_result=email_result,
        slack_result=slack_result,
        first_to_commit="slack",
    )

    assert hook_fired is True
    assert alert_id_email == alert_id_slack
    assert sorted(sends) == ["email", "slack"]

    with sqlite3.connect(db_path) as reader:
        row = reader.execute(
            "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = ?",
            (alert_id_email,),
        ).fetchone()
    assert row is not None
    assert set(deserialize_json_array(row[0])) == expected_delivered
    assert deserialize_json_object(row[1]) == expected_errors


def _seed_sqlite_alert_row(conn: sqlite3.Connection, *, filing_id: int = 900) -> int:
    fired = FiredAlert(
        rule=_build_rule(channels=["email", "slack"]),
        event=AlertEvent(
            event_type="new_filing",
            manager_id=1,
            payload={"filing_id": filing_id, "type": "13F-HR"},
        ),
        channels=["email", "slack"],
    )
    return insert_pending_alert(conn, fired)


@pytest.mark.parametrize(
    ("seed_channels", "expected_channels"),
    [
        pytest.param('["slack"]', ["slack", "email"], id="valid-control"),
        pytest.param("{not-json", ["email"], id="malformed-json"),
        pytest.param('{"slack":true}', ["email"], id="wrong-container-object"),
        pytest.param("42", ["email"], id="wrong-container-scalar"),
        pytest.param("", ["email"], id="empty-string"),
    ],
)
def test_record_delivery_success_normalizes_malformed_and_non_array_channels(
    tmp_path, seed_channels, expected_channels
):
    db_path = tmp_path / "normalize-channels.db"
    conn = _setup_db(db_path)
    try:
        alert_id = _seed_sqlite_alert_row(conn)
        conn.execute(
            "UPDATE alert_history SET delivered_channels = ? WHERE alert_id = ?",
            (seed_channels, alert_id),
        )
        conn.commit()

        record_delivery_success(conn, alert_id, "email")
    finally:
        conn.close()

    with sqlite3.connect(db_path) as reader:
        row = reader.execute(
            "SELECT delivered_channels FROM alert_history WHERE alert_id = ?",
            (alert_id,),
        ).fetchone()
    assert row is not None
    assert deserialize_json_array(row[0]) == expected_channels


@pytest.mark.parametrize(
    ("seed_errors", "expected_errors"),
    [
        pytest.param(
            '{"slack":"HTTP 500"}',
            {"slack": "HTTP 500", "email": "SMTP 550"},
            id="valid-control",
        ),
        pytest.param(None, {"email": "SMTP 550"}, id="null-value"),
        pytest.param("{not-json", {"email": "SMTP 550"}, id="malformed-json"),
        pytest.param('["slack"]', {"email": "SMTP 550"}, id="wrong-container-array"),
        pytest.param("42", {"email": "SMTP 550"}, id="wrong-container-scalar"),
    ],
)
def test_record_delivery_error_normalizes_malformed_and_non_object_errors(
    tmp_path, seed_errors, expected_errors
):
    db_path = tmp_path / "normalize-errors.db"
    conn = _setup_db(db_path)
    try:
        alert_id = _seed_sqlite_alert_row(conn)
        conn.execute(
            "UPDATE alert_history SET delivery_errors = ? WHERE alert_id = ?",
            (seed_errors, alert_id),
        )
        conn.commit()

        record_delivery_error(conn, alert_id, "email", "SMTP 550")
    finally:
        conn.close()

    with sqlite3.connect(db_path) as reader:
        row = reader.execute(
            "SELECT delivery_errors FROM alert_history WHERE alert_id = ?",
            (alert_id,),
        ).fetchone()
    assert row is not None
    assert deserialize_json_object(row[0]) == expected_errors


def test_record_delivery_success_deduplicates_repeated_channel(tmp_path):
    db_path = tmp_path / "dedup-channel.db"
    conn = _setup_db(db_path)
    try:
        alert_id = _seed_sqlite_alert_row(conn)
        record_delivery_success(conn, alert_id, "email")
        record_delivery_success(conn, alert_id, "email")
        # Distinct channel control ensures non-duplicate writes still append normally.
        record_delivery_success(conn, alert_id, "slack")
        record_delivery_success(conn, alert_id, "email")
    finally:
        conn.close()

    with sqlite3.connect(db_path) as reader:
        row = reader.execute(
            "SELECT delivered_channels FROM alert_history WHERE alert_id = ?",
            (alert_id,),
        ).fetchone()
    assert row is not None
    assert deserialize_json_array(row[0]) == ["email", "slack"]


def test_record_delivery_writers_raise_value_error_for_missing_alert(tmp_path):
    db_path = tmp_path / "missing-alert.db"
    conn = _setup_db(db_path)
    try:
        alert_id = _seed_sqlite_alert_row(conn)
        missing_id = alert_id + 999

        # Valid-row control succeeds for both writers.
        record_delivery_success(conn, alert_id, "email")
        record_delivery_error(conn, alert_id, "slack", "HTTP 502")

        with pytest.raises(ValueError, match=f"Alert history row not found: {missing_id}"):
            record_delivery_success(conn, missing_id, "email")

        with pytest.raises(ValueError, match=f"Alert history row not found: {missing_id}"):
            record_delivery_error(conn, missing_id, "slack", "HTTP 502")
    finally:
        conn.close()

    with sqlite3.connect(db_path) as reader:
        row = reader.execute(
            "SELECT delivered_channels, delivery_errors FROM alert_history WHERE alert_id = ?",
            (alert_id,),
        ).fetchone()
    assert row is not None
    assert deserialize_json_array(row[0]) == ["email"]
    assert deserialize_json_object(row[1]) == {"slack": "HTTP 502"}
