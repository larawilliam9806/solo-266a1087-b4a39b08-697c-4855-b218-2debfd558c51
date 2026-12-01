"""Allow ``python -m app`` to start the server."""

from __future__ import annotations

import os

import uvicorn


def main() -> None:
    uvicorn.run(
        "app.main:app",
        host=os.environ.get("TAIL_HOST", "0.0.0.0"),
        port=int(os.environ.get("TAIL_PORT", "8000")),
        workers=1,  # single process by design: staging lives in memory
        log_level=os.environ.get("TAIL_LOG_LEVEL", "info"),
    )


if __name__ == "__main__":
    main()
