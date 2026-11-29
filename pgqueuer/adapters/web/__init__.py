"""Web dashboard adapter: FastAPI + htmx insights and management UI."""

from __future__ import annotations

from pgqueuer.adapters.web.app import create_web_app as create_web_app
from pgqueuer.adapters.web.routes import create_web_router as create_web_router
