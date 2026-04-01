# -*- coding: utf-8 -*-
"""Shared FastAPI app reference for channels that need to register HTTP routes.

Channels that require inbound HTTP endpoints (e.g. webhook-based channels)
can call get_shared_app() in their start() method to obtain the FastAPI app
and add routes dynamically.  _app.py sets this reference after creating the
FastAPI application instance.
"""

from __future__ import annotations

from typing import Any, Optional

_app: Optional[Any] = None


def set_shared_app(app: Any) -> None:
    """Store the FastAPI app instance.  Called once from _app.py."""
    global _app
    _app = app


def get_shared_app() -> Optional[Any]:
    """Return the shared FastAPI app, or None if not yet initialised."""
    return _app
