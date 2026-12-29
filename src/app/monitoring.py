from __future__ import annotations

from typing import Any

import sentry_sdk
from sentry_sdk.integrations.fastapi import FastApiIntegration

from app.config import Settings


SENSITIVE_REQUEST_HEADERS = {
    "authorization",
    "cookie",
    "proxy-authorization",
    "set-cookie",
    "x-bot-registration-key",
    "x-tournament-invitation",
}


def _redact_sensitive_request_data(event: dict[str, Any]) -> dict[str, Any]:
    request = event.get("request")
    if not isinstance(request, dict):
        return event

    # Spectator links are bearer credentials, carried in the watch body.
    if str(request.get("url", "")).partition("?")[0].rstrip("/").endswith("/watch"):
        request.pop("data", None)

    headers = request.get("headers")
    if not isinstance(headers, dict):
        return event

    for name in list(headers):
        if name.lower() in SENSITIVE_REQUEST_HEADERS:
            headers[name] = "[Filtered]"
    return event


def before_send(event: dict[str, Any], hint: dict[str, Any]) -> dict[str, Any] | None:
    return _redact_sensitive_request_data(event)


def configure_sentry(settings: Settings) -> bool:
    if not settings.SENTRY_DSN:
        return False

    sentry_sdk.init(
        dsn=settings.SENTRY_DSN,
        environment=settings.ENVIRONMENT,
        release=f"ks-backend@{settings.APP_VERSION}",
        send_default_pii=settings.SENTRY_SEND_DEFAULT_PII,
        traces_sample_rate=settings.SENTRY_TRACES_SAMPLE_RATE,
        integrations=[FastApiIntegration(transaction_style="endpoint")],
        before_send=before_send,
    )
    sentry_sdk.set_tag("service", "ks-backend")
    return True


def capture_backend_restart(settings: Settings) -> str | None:
    if not settings.SENTRY_DSN:
        return None

    sentry_sdk.set_tag("startup_event", "backend_restart")
    sentry_sdk.set_context(
        "backend_restart",
        {
            "version": settings.APP_VERSION,
            "environment": settings.ENVIRONMENT,
        },
    )
    return sentry_sdk.capture_message("ks-backend restarted", level="info")
