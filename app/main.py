"""Entry point: ``uvicorn app.main:app`` or ``python -m app``."""

from __future__ import annotations

from .api import create_app

app = create_app()
