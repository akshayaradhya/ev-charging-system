"""Control state for one staged simulator run, held only while its process is alive."""

from enum import StrEnum
from threading import Lock
from uuid import UUID

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel


class Stage(StrEnum):
    """States visible to the controller of a staged run."""

    STARTING = "starting"
    START_OUTCOME_UNKNOWN = "start_outcome_unknown"
    INITIAL_READY = "initial_ready"
    ADVANCING = "advancing"
    ADVANCE_OUTCOME_UNKNOWN = "advance_outcome_unknown"
    RECOVERY_READY = "recovery_ready"
    FINISHING = "finishing"
    FINISHED = "finished"
    FAILED = "failed"
    FAILED_WITH_STOP = "failed_with_stop"
    STOP_FAILED = "stop_failed"
    OUTCOME_UNKNOWN = "outcome_unknown"


class ControlRequest(BaseModel):
    """Identify one control request so retries do not repeat it."""

    request_id: UUID


class RunView(BaseModel):
    """A snapshot of the control state for a single run."""

    run_id: UUID
    stage: Stage
    station_id: UUID
    connector_id: int
    transaction_id: int | None
    failure_detail: str | None
    stop_failure_detail: str | None
    advance_request_id: UUID | None
    finish_request_id: UUID | None


class RunControl:
    """Serialize requests and transitions for a single in-memory run."""

    def __init__(self, run_id: UUID, station_id: UUID, connector_id: int) -> None:
        """Create a run for a registered station and connector."""
        if connector_id <= 0:
            raise ValueError("connector identifier must be positive")
        self.run_id: UUID = run_id
        self.station_id: UUID = station_id
        self.connector_id: int = connector_id
        self._stage: Stage = Stage.STARTING
        self._transaction_id: int | None = None
        self._failure_detail: str | None = None
        self._stop_failure_detail: str | None = None
        self._advance_id: UUID | None = None
        self._finish_id: UUID | None = None
        self._lock: Lock = Lock()

    def _snapshot(self) -> RunView:
        """Build a snapshot while the caller holds the lock."""
        return RunView(
            run_id=self.run_id,
            stage=self._stage,
            station_id=self.station_id,
            connector_id=self.connector_id,
            transaction_id=self._transaction_id,
            failure_detail=self._failure_detail,
            stop_failure_detail=self._stop_failure_detail,
            advance_request_id=self._advance_id,
            finish_request_id=self._finish_id,
        )

    def view(self) -> RunView:
        """Return the current stage and accepted request identifiers."""
        with self._lock:
            return self._snapshot()

    def bind_session(self, station_id: UUID, connector_id: int, transaction_id: int) -> RunView:
        """Record a session from the acknowledged start response."""
        if transaction_id <= 0:
            raise ValueError("transaction identifier must be positive")
        with self._lock:
            if station_id != self.station_id or connector_id != self.connector_id:
                raise ValueError("session does not match the run's station and connector")
            if self._stage != Stage.STARTING or self._transaction_id is not None:
                raise ValueError("session is already identified or run has started")
            self._transaction_id = transaction_id
            return self._snapshot()

    def transition(
        self, expected: Stage, target: Stage, failure_detail: str | None = None
    ) -> RunView:
        """Apply a simulator transition after the caller verifies its outcome."""
        allowed: set[tuple[Stage, Stage]] = {
            (Stage.STARTING, Stage.INITIAL_READY),
            (Stage.STARTING, Stage.START_OUTCOME_UNKNOWN),
            (Stage.START_OUTCOME_UNKNOWN, Stage.FAILED),
            (Stage.ADVANCING, Stage.RECOVERY_READY),
            (Stage.ADVANCING, Stage.ADVANCE_OUTCOME_UNKNOWN),
            (Stage.ADVANCE_OUTCOME_UNKNOWN, Stage.RECOVERY_READY),
            (Stage.ADVANCE_OUTCOME_UNKNOWN, Stage.FAILED),
            (Stage.FINISHING, Stage.FINISHED),
            (Stage.FINISHING, Stage.FAILED_WITH_STOP),
            (Stage.FINISHING, Stage.STOP_FAILED),
            (Stage.FINISHING, Stage.OUTCOME_UNKNOWN),
            (Stage.OUTCOME_UNKNOWN, Stage.FINISHED),
            (Stage.OUTCOME_UNKNOWN, Stage.FAILED_WITH_STOP),
            (Stage.OUTCOME_UNKNOWN, Stage.STOP_FAILED),
            (Stage.STARTING, Stage.FAILED),
            (Stage.INITIAL_READY, Stage.FAILED),
            (Stage.ADVANCING, Stage.FAILED),
            (Stage.RECOVERY_READY, Stage.FAILED),
        }
        with self._lock:
            if self._stage != expected or (expected, target) not in allowed:
                raise ValueError("invalid run transition")
            if target == Stage.INITIAL_READY and self._transaction_id is None:
                raise ValueError("session must be identified before initial readiness")
            if target == Stage.FINISHED and self._failure_detail is not None:
                raise ValueError("failed scenario cannot be marked finished")
            if target == Stage.FAILED_WITH_STOP and self._failure_detail is None:
                raise ValueError("scenario failure is required")
            if target in {Stage.FAILED, Stage.STOP_FAILED}:
                if failure_detail is None or not failure_detail.strip():
                    raise ValueError("failure detail is required")
                if target == Stage.FAILED:
                    self._failure_detail = failure_detail
                else:
                    self._stop_failure_detail = failure_detail
            elif failure_detail is not None:
                raise ValueError("failure detail is only valid for failures")
            self._stage = target
            return self._snapshot()

    def request_advance(self, request_id: UUID) -> RunView:
        """Accept one advance; return its current state when the request is retried."""
        with self._lock:
            if self._advance_id == request_id:
                return self._snapshot()
            if self._stage != Stage.INITIAL_READY or self._advance_id is not None:
                raise ValueError("advance is not available")
            self._advance_id = request_id
            self._stage = Stage.ADVANCING
            return self._snapshot()

    def request_finish(self, request_id: UUID) -> RunView:
        """Accept one finish request for an identified, inactive control stage."""
        with self._lock:
            if self._finish_id == request_id:
                return self._snapshot()
            if self._stage not in {
                Stage.INITIAL_READY,
                Stage.RECOVERY_READY,
                Stage.FAILED,
            }:
                raise ValueError("finish is not available")
            if self._transaction_id is None:
                raise ValueError("session is not identified")
            self._finish_id = request_id
            self._stage = Stage.FINISHING
            return self._snapshot()


def create_control_app(
    control: RunControl, advance_enabled: bool = True, finish_after_failure: bool = True
) -> FastAPI:
    """Expose the state of one run without adding routes to the gateway."""
    app = FastAPI()

    def require_run(run_id: UUID) -> None:
        """Reject requests for any other run."""
        if run_id != control.run_id:
            raise HTTPException(status_code=404, detail="run not found")

    @app.get("/runs/{run_id}", response_model=RunView)
    async def get_run(run_id: UUID) -> RunView:
        """Return the current control snapshot."""
        require_run(run_id)
        return control.view()

    @app.post("/runs/{run_id}/advance", response_model=RunView, status_code=202)
    async def advance(run_id: UUID, request: ControlRequest) -> RunView:
        """Request the next stage or reconcile a previously accepted request."""
        require_run(run_id)
        if not advance_enabled:
            raise HTTPException(status_code=409, detail="advance is not available")
        try:
            return control.request_advance(request_id=request.request_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/finish", response_model=RunView, status_code=202)
    async def finish(run_id: UUID, request: ControlRequest) -> RunView:
        """Request a stop or reconcile a previously accepted finish request."""
        require_run(run_id)
        if not finish_after_failure and control.view().stage == Stage.FAILED:
            raise HTTPException(status_code=409, detail="finish is not available")
        try:
            return control.request_finish(request_id=request.request_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    return app
