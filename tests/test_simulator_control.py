"""Verify the in-memory control contract for a single staged simulator run."""

from concurrent.futures import ThreadPoolExecutor
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from app.simulator_control import RunControl, Stage, create_control_app


def test_control_requests_and_retries() -> None:
    """Reject early requests and reconcile accepted advance and finish requests."""
    run_id: UUID = uuid4()
    advance_id: UUID = uuid4()
    finish_id: UUID = uuid4()
    station_id: UUID = uuid4()
    control = RunControl(run_id=run_id, station_id=station_id, connector_id=1)
    with TestClient(create_control_app(control=control)) as client:
        path: str = f"/runs/{run_id}"
        assert client.get(f"/runs/{uuid4()}").status_code == 404
        early = client.post(f"{path}/advance", json={"request_id": str(advance_id)})
        assert early.status_code == 409
        assert client.post(f"{path}/finish", json={"request_id": str(finish_id)}).status_code == 409
        control.bind_session(station_id=station_id, connector_id=1, transaction_id=42)
        control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
        snapshot = client.get(path).json()
        assert snapshot["station_id"] == str(station_id)
        assert snapshot["connector_id"] == 1 and snapshot["transaction_id"] == 42
        first = client.post(f"{path}/advance", json={"request_id": str(advance_id)})
        assert first.status_code == 202 and first.json()["stage"] == "advancing"
        assert client.post(f"{path}/advance", json={"request_id": str(uuid4())}).status_code == 409
        assert client.post(f"{path}/finish", json={"request_id": str(finish_id)}).status_code == 409
        control.transition(expected=Stage.ADVANCING, target=Stage.RECOVERY_READY)
        retry = client.post(f"{path}/advance", json={"request_id": str(advance_id)})
        assert retry.status_code == 202 and retry.json()["stage"] == "recovery_ready"
        finish = client.post(f"{path}/finish", json={"request_id": str(finish_id)})
        assert finish.status_code == 202 and finish.json()["stage"] == "finishing"
        control.transition(expected=Stage.FINISHING, target=Stage.FINISHED)
        retry = client.post(f"{path}/finish", json={"request_id": str(finish_id)})
        assert retry.status_code == 202 and retry.json()["stage"] == "finished"
        assert client.post(f"{path}/finish", json={"request_id": str(uuid4())}).status_code == 409
        assert client.get(path).json()["finish_request_id"] == str(finish_id)


def test_concurrent_distinct_advances_accept_one() -> None:
    """Concurrent requests cannot both claim the same stage."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)

    def advance(request_id: UUID) -> bool:
        """Record whether this caller obtained the advance."""
        try:
            control.request_advance(request_id=request_id)
            return True
        except ValueError:
            return False

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes: list[bool] = list(executor.map(advance, [uuid4(), uuid4()]))
    assert sorted(outcomes) == [False, True]
    assert control.view().stage == Stage.ADVANCING


def test_stop_outcome_is_not_assumed() -> None:
    """An uncertain finish remains distinguishable from a confirmed stop."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    request_id: UUID = uuid4()
    control.request_finish(request_id=request_id)
    control.transition(expected=Stage.FINISHING, target=Stage.OUTCOME_UNKNOWN)
    assert control.request_finish(request_id=request_id).stage == Stage.OUTCOME_UNKNOWN
    control.transition(expected=Stage.OUTCOME_UNKNOWN, target=Stage.FINISHED)
    assert control.request_finish(request_id=request_id).stage == Stage.FINISHED


def test_failed_run_can_request_cleanup_and_reports_stop_failure() -> None:
    """Retain the setup failure and distinguish a confirmed stop failure."""
    run_id: UUID = uuid4()
    station_id: UUID = uuid4()
    control = RunControl(run_id=run_id, station_id=station_id, connector_id=2)
    control.bind_session(station_id=station_id, connector_id=2, transaction_id=17)
    control.transition(
        expected=Stage.STARTING, target=Stage.FAILED, failure_detail="readings unavailable"
    )
    request_id: UUID = uuid4()
    with TestClient(create_control_app(control=control)) as client:
        path: str = f"/runs/{run_id}"
        response = client.post(f"{path}/finish", json={"request_id": str(request_id)})
        assert response.status_code == 202 and response.json()["stage"] == "finishing"
        control.transition(
            expected=Stage.FINISHING, target=Stage.STOP_FAILED, failure_detail="stop rejected"
        )
        view = client.get(path).json()
        assert view["stage"] == "stop_failed"
        assert view["failure_detail"] == "readings unavailable"
        assert view["stop_failure_detail"] == "stop rejected"
        assert view["station_id"] == str(station_id)
        assert view["connector_id"] == 2 and view["transaction_id"] == 17
        retry = client.post(f"{path}/finish", json={"request_id": str(request_id)})
        assert retry.status_code == 202 and retry.json()["stage"] == "stop_failed"


def test_identifiers_and_failure_details_are_required_when_known() -> None:
    """Do not present an unidentified session as ready or silently replace it."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    with pytest.raises(ValueError, match="identified"):
        control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    with pytest.raises(ValueError, match="failure detail"):
        control.transition(expected=Stage.STARTING, target=Stage.FAILED)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=17)
    with pytest.raises(ValueError, match="already identified"):
        control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=18)


def test_failed_run_without_identified_session_cannot_request_stop() -> None:
    """A stop cannot be requested without a transaction to address."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.transition(expected=Stage.STARTING, target=Stage.FAILED, failure_detail="start failed")
    with pytest.raises(ValueError, match="session is not identified"):
        control.request_finish(request_id=uuid4())


def test_uncertain_start_does_not_bind_a_candidate_session() -> None:
    """An existing session on the connector does not prove it belongs to the run."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    with pytest.raises(ValueError, match="does not match"):
        control.bind_session(station_id=uuid4(), connector_id=1, transaction_id=42)
    with pytest.raises(ValueError, match="does not match"):
        control.bind_session(station_id=control.station_id, connector_id=2, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.START_OUTCOME_UNKNOWN)
    with pytest.raises(ValueError, match="already identified or run has started"):
        control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    with TestClient(create_control_app(control=control)) as client:
        snapshot = client.get(f"/runs/{control.run_id}").json()
        assert snapshot["stage"] == "start_outcome_unknown"
        assert snapshot["station_id"] == str(control.station_id)
        assert snapshot["connector_id"] == 1 and snapshot["transaction_id"] is None


def test_uncertain_stop_can_be_resolved_as_failure() -> None:
    """Preserve the same request while recording a verified stop failure."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    request_id: UUID = uuid4()
    control.request_finish(request_id=request_id)
    control.transition(expected=Stage.FINISHING, target=Stage.OUTCOME_UNKNOWN)
    with pytest.raises(ValueError, match="failure detail"):
        control.transition(expected=Stage.OUTCOME_UNKNOWN, target=Stage.STOP_FAILED)
    control.transition(
        expected=Stage.OUTCOME_UNKNOWN, target=Stage.STOP_FAILED, failure_detail="stop rejected"
    )
    view = control.request_finish(request_id=request_id)
    assert view.stage == Stage.STOP_FAILED and view.stop_failure_detail == "stop rejected"


def test_uncertain_advance_retry_does_not_start_another_advance() -> None:
    """Keep an uncertain advance identifiable until the caller verifies its outcome."""
    run_id: UUID = uuid4()
    request_id: UUID = uuid4()
    control = RunControl(run_id=run_id, station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    with TestClient(create_control_app(control=control)) as client:
        path: str = f"/runs/{run_id}/advance"
        assert client.post(path, json={"request_id": str(request_id)}).status_code == 202
        control.transition(expected=Stage.ADVANCING, target=Stage.ADVANCE_OUTCOME_UNKNOWN)
        retry = client.post(path, json={"request_id": str(request_id)})
        assert retry.status_code == 202 and retry.json()["stage"] == "advance_outcome_unknown"
        assert client.post(path, json={"request_id": str(uuid4())}).status_code == 409
        control.transition(expected=Stage.ADVANCE_OUTCOME_UNKNOWN, target=Stage.RECOVERY_READY)
        retry = client.post(path, json={"request_id": str(request_id)})
        assert retry.json()["stage"] == "recovery_ready"
        assert retry.json()["advance_request_id"] == str(request_id)


def test_reconciled_advance_failure_can_be_cleaned_up() -> None:
    """A verified advance failure can move to cleanup without another advance."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    control.request_advance(request_id=uuid4())
    control.transition(expected=Stage.ADVANCING, target=Stage.ADVANCE_OUTCOME_UNKNOWN)
    control.transition(
        expected=Stage.ADVANCE_OUTCOME_UNKNOWN,
        target=Stage.FAILED,
        failure_detail="advance rejected",
    )
    assert control.request_finish(request_id=uuid4()).stage == Stage.FINISHING
