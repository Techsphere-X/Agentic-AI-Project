"""Connection monitor: live DAG refresh, health transitions, liveness and the refresh endpoint."""

import uuid
from datetime import timedelta

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.db.base import utcnow
from app.models.airflow import AirflowConnection, MonitoredDag
from app.models.audit_log import AuditLog
from app.orchestration.airflow import factory
from app.services import airflow_service, connection_monitor_service
from tests.fake_airflow import FakeAirflow

CONNS = "/api/v1/airflow/connections"
LIVE = {
    "name": "prod-airflow",
    "environment": "PROD",
    "kind": "LIVE",
    "base_url": "http://airflow.test:8080",
    "auth_type": "BASIC",
    "username": "admin",
    "secret": "admin",
}


class Switchable:
    """Fake Airflow that can be taken offline (connection refused)."""

    def __init__(self) -> None:
        self.server = FakeAirflow(major=3)
        self.down = False

    def handler(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            raise httpx.ConnectError("Connection refused", request=request)
        return self.server.handler(request)


@pytest.fixture
def airflow(monkeypatch: pytest.MonkeyPatch) -> Switchable:
    fake = Switchable()
    monkeypatch.setattr(factory, "live_transport", httpx.MockTransport(fake.handler))
    return fake


@pytest.fixture
def conn_id(client: TestClient, admin_headers: dict) -> uuid.UUID:
    response = client.post(CONNS, json=LIVE, headers=admin_headers)
    assert response.status_code == 201, response.text
    return uuid.UUID(response.json()["id"])


def _conn(db: Session, conn_id: uuid.UUID) -> AirflowConnection:
    db.expire_all()
    conn = db.get(AirflowConnection, conn_id)
    assert conn is not None
    return conn


def _transitions(db: Session) -> list[dict]:
    return [
        a.details
        for a in db.scalars(
            select(AuditLog)
            .where(AuditLog.action == "airflow_conn.status_changed")
            .order_by(AuditLog.created_at)
        )
    ]


def test_cycle_refreshes_dags_and_marks_healthy(
    db: Session, airflow: Switchable, conn_id: uuid.UUID
) -> None:
    summary = connection_monitor_service.run_cycle(db)
    assert (summary.connections, summary.healthy, summary.failing) == (1, 1, 0)

    conn = _conn(db, conn_id)
    assert conn.last_health_status == "HEALTHY"
    assert conn.is_live and not conn.status_stale
    dags = db.scalars(select(MonitoredDag).where(MonitoredDag.connection_id == conn_id)).all()
    assert sorted(d.dag_id for d in dags) == ["etl_a", "etl_b"]

    # DAG removed in Airflow is marked not present on the next cycle.
    airflow.server.dags = airflow.server.dags[:1]
    conn = _conn(db, conn_id)
    conn.next_monitor_at = None
    db.commit()
    connection_monitor_service.run_cycle(db)
    db.expire_all()
    present = {d.dag_id: d.is_present for d in db.scalars(select(MonitoredDag))}
    assert present == {"etl_a": True, "etl_b": False}


def test_cycle_skips_fresh_dag_sync(
    db: Session, airflow: Switchable, conn_id: uuid.UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection_monitor_service.run_cycle(db)
    monkeypatch.setattr(get_settings(), "AIRFLOW_DAG_SYNC_MIN_INTERVAL_SECONDS", 3600)
    airflow.server.dags = []

    summary = connection_monitor_service.run_cycle(db)

    assert summary.skipped == 1
    assert {d.dag_id for d in db.scalars(select(MonitoredDag)).all()} == {"etl_a", "etl_b"}


def test_healthy_connection_uses_cached_dags_until_next_poll(
    db: Session, airflow: Switchable, conn_id: uuid.UUID
) -> None:
    connection_monitor_service.run_cycle(db)
    request_count = len(airflow.server.requests)

    summary = connection_monitor_service.run_cycle(db)

    assert summary.skipped == 1
    assert summary.poll_requests == 0
    assert len(airflow.server.requests) == request_count
    assert _conn(db, conn_id).last_dag_hash is not None


def test_unchanged_dags_skip_reconciliation_writes(
    db: Session, airflow: Switchable, conn_id: uuid.UUID
) -> None:
    connection_monitor_service.run_cycle(db)
    conn = _conn(db, conn_id)
    conn.next_monitor_at = None
    db.commit()

    summary = connection_monitor_service.run_cycle(db)

    assert summary.unchanged == 1
    assert summary.dag_changes == 0
    assert summary.poll_requests == 1


def test_failed_connection_backoff_is_persisted(
    db: Session, airflow: Switchable, conn_id: uuid.UUID
) -> None:
    connection_monitor_service.run_cycle(db)
    airflow.down = True
    conn = _conn(db, conn_id)
    conn.next_monitor_at = None
    db.commit()

    connection_monitor_service.run_cycle(db)
    conn = _conn(db, conn_id)
    request_count = len(airflow.server.requests)

    summary = connection_monitor_service.run_cycle(db)

    assert conn.last_health_status == "UNREACHABLE"
    assert conn.monitor_failure_count == 1
    assert conn.next_monitor_at is not None
    assert summary.skipped == 1
    assert len(airflow.server.requests) == request_count


def test_cycle_refreshes_when_one_dag_is_stale(
    db: Session, airflow: Switchable, conn_id: uuid.UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection_monitor_service.run_cycle(db)
    monkeypatch.setattr(get_settings(), "AIRFLOW_DAG_SYNC_MIN_INTERVAL_SECONDS", 3600)
    conn = _conn(db, conn_id)
    now = utcnow()
    dags = {dag.dag_id: dag for dag in conn.dags}
    dags["etl_a"].last_synced_at = now - timedelta(hours=2)
    dags["etl_b"].last_synced_at = now
    db.commit()

    assert airflow_service.dag_sync_due(conn, now) is True
    airflow.server.dags = []
    conn.next_monitor_at = None
    db.commit()
    summary = connection_monitor_service.run_cycle(db)

    assert summary.skipped == 0
    assert all(not dag.is_present for dag in db.scalars(select(MonitoredDag)).all())


def test_outage_and_recovery_are_detected_and_audited_once(
    db: Session, airflow: Switchable, conn_id: uuid.UUID
) -> None:
    connection_monitor_service.run_cycle(db)
    airflow.down = True
    conn = _conn(db, conn_id)
    conn.next_monitor_at = None
    db.commit()
    connection_monitor_service.run_cycle(db)
    conn = _conn(db, conn_id)
    conn.next_monitor_at = None
    db.commit()
    connection_monitor_service.run_cycle(db)  # still down: no second transition record

    conn = _conn(db, conn_id)
    assert conn.last_health_status == "UNREACHABLE"
    assert not conn.is_live

    airflow.down = False
    conn = _conn(db, conn_id)
    conn.next_monitor_at = None
    db.commit()
    connection_monitor_service.run_cycle(db)
    assert _conn(db, conn_id).is_live
    assert [(t["from"], t["to"]) for t in _transitions(db)] == [
        ("UNKNOWN", "HEALTHY"),
        ("HEALTHY", "UNREACHABLE"),
        ("UNREACHABLE", "HEALTHY"),
    ]


def test_healthy_but_stale_is_not_live(
    db: Session, airflow: Switchable, conn_id: uuid.UUID
) -> None:
    connection_monitor_service.run_cycle(db)
    conn = _conn(db, conn_id)
    settings = get_settings()
    too_old = (
        2
        * max(
            settings.AIRFLOW_MONITOR_INTERVAL_SECONDS,
            settings.AIRFLOW_HEALTHY_POLL_INTERVAL_SECONDS,
        )
        + settings.AIRFLOW_CONNECT_TIMEOUT_SECONDS
        + settings.AIRFLOW_READ_TIMEOUT_SECONDS
        + 1
    )
    conn.last_checked_at = utcnow() - timedelta(seconds=too_old)
    db.commit()

    conn = _conn(db, conn_id)
    assert conn.last_health_status == "HEALTHY"
    assert conn.status_stale and not conn.is_live


def test_inactive_connection_is_skipped(
    db: Session, airflow: Switchable, conn_id: uuid.UUID
) -> None:
    conn = _conn(db, conn_id)
    conn.is_active = False
    db.commit()
    assert connection_monitor_service.run_cycle(db).connections == 0
    assert not _conn(db, conn_id).is_live


def test_refresh_endpoint(
    client: TestClient,
    airflow: Switchable,
    conn_id: uuid.UUID,
    operator_headers: dict,
    viewer_headers: dict,
) -> None:
    url = f"{CONNS}/{conn_id}/refresh"
    assert client.post(url, headers=viewer_headers).status_code == 403

    body = client.post(url, headers=operator_headers).json()
    assert body["last_health_status"] == "HEALTHY" and body["is_live"] is True

    airflow.down = True
    body = client.post(url, headers=operator_headers).json()
    assert body["last_health_status"] == "UNREACHABLE" and body["is_live"] is False

    listed = client.get(CONNS, headers=viewer_headers).json()["items"][0]
    assert listed["is_live"] is False and listed["status_stale"] is False
