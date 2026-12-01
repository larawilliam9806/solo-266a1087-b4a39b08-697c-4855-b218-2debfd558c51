"""Test fixtures: a controllable clock and a fresh sampler per test."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.config import Settings
from app.sampler import TailSampler
from app.storage import ArchiveStore


class FakeClock:
    def __init__(self, start: int = 1_700_000_000_000) -> None:
        self.now = start

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


@pytest.fixture()
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture()
def settings(tmp_path) -> Settings:
    return Settings(
        db_path=str(tmp_path / "traces.db"),
        retention_ms=60_000,
        max_staged_spans=100,
        sweep_interval_ms=10_000,
        retry_base_ms=1_000,
        retry_max_ms=5_000,
    )


@pytest.fixture()
def store(settings) -> ArchiveStore:
    return ArchiveStore(settings.db_path)


@pytest.fixture()
def sampler(settings, store, clock) -> TailSampler:
    return TailSampler(store, settings, clock=clock)


@pytest.fixture()
def client(settings, store, sampler) -> TestClient:
    app = create_app(settings=settings, store=store, sampler=sampler,
                     start_sweeper=False)
    with TestClient(app) as c:
        yield c
