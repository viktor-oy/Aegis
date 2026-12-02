from __future__ import annotations

# sets up the shared log format before the first line
import services.pkg.pylogger.logger  # noqa: F401
import uvicorn


def main() -> int:
    # log_config=None: uvicorn's loggers go through the shared format instead of its own handlers
    uvicorn.run("services.composer.api:app", host="0.0.0.0", port=8080, log_config=None)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
