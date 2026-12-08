"""Switchyard, the gateway that a run's real model calls can go through.

Switchyard (https://github.com/dunkhong3/switchyard) is our self-hosted
gateway for large language models, which means one endpoint that answers in
each provider's own format and sends each request to the cheapest model that
is likely to answer it well, with budgets, a ledger of every call and labels
that teach its router. A run never needs it, and it is used only when the
environment names one, with SWITCHYARD_URL and SWITCHYARD_API_KEY, or with
ANTHROPIC_BASE_URL and an ANTHROPIC_API_KEY that is a Switchyard key, which
starts with 'syk_', because an older setup pointed the Anthropic SDK at it.

A model named `switchyard:<name>` goes through the gateway in the Anthropic
Messages format, whichever provider serves it, so `switchyard:auto` lets the
gateway choose the model of every call and `switchyard:anthropic/claude-haiku-5-5`
pins one. Such a run gains four things. Every call of one attempt carries the
same session ID, so the gateway keeps the attempt on one model and its prompt
cache warm, and every call spends from a lease, which is a spending envelope
the supervisor opens for the run with what is left of its money budget, so the
gateway stops a run that overspends even if our own count were wrong. Each
call costs what the gateway charged for it, read from its answer, rather than a
guess from a price list that may not know the model, and once the run is over
every call is labelled with what the coordinator decided about its attempt, so
the gateway's router learns which models do our work well.

Everything here is plain HTTP and nothing imports Switchyard, so each project
runs without the other, and the lease of a run is recorded as an event, so a
machine that joins the run finds it in Postgres like everything else it shares.
"""

import asyncio
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy import select
from sqlalchemy.engine import Row
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from lha.config import DEFAULT_BUDGET_USD
from lha.db import crud
from lha.db.models import events

PREFIX = "switchyard:"  # a model that goes through the gateway, such as switchyard:auto
ROUTED = ("auto", "economy", "quality", "private")  # the gateway's own models, sent as switchyard/<name>
KEY_PREFIX = "syk_"  # how every Switchyard key starts
LEASE_ENV = "LHA_GATEWAY_LEASE"  # the run's lease, which a supervisor hands to the workers it starts
MAX_LEASE_SECONDS = 86_400  # the longest lease the gateway grants unless its config says otherwise
LEASE_MARGIN_SECONDS = 900  # a lease outlives the run's time limit by this much
# The task every call is filed under, because each one is a step of an agent
# that calls tools, so the gateway counts our labels under one task rather
# than a task it guesses from the words of each prompt.
TASK_HINT = "tool_step"
# Failed attempts that were the model's own doing, which are an output that
# broke its schema, a result the coordinator's checks refused and a request
# for something the task is not about. A tool that timed out or a window that
# was too small says nothing about the model, so it gets no label.
MODEL_FAULTS = ("invalid_output", "rejected", "wrong_call")
VERDICTS = ("accept", "retry", "fail")  # the decisions that end an attempt
FEEDBACK_CONCURRENCY = 8
CALL_TIMEOUT_SECONDS = 600.0  # a call through the gateway may wait on a slow model
CONTROL_TIMEOUT_SECONDS = 10.0  # leases, labels and the check before a run


@dataclass(frozen=True)
class Gateway:
    """Where the gateway is, and the key our calls present to it."""

    url: str
    key: str = field(repr=False)  # never printed, logged or stored

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Gateway | None":
        if (url := env.get("SWITCHYARD_URL")) and (key := env.get("SWITCHYARD_API_KEY")):
            return cls(url.rstrip("/"), key)
        url, key = env.get("ANTHROPIC_BASE_URL"), env.get("ANTHROPIC_API_KEY", "")
        if url and key.startswith(KEY_PREFIX):
            return cls(url.rstrip("/"), key)
        return None

    @property
    def auth(self) -> dict[str, str]:
        return {"authorization": f"Bearer {self.key}"}


def is_gateway_model(model: str) -> bool:
    return model.startswith(PREFIX)


def wire_name(model: str) -> str:
    """The model the gateway is asked for, where switchyard:auto is its own switchyard/auto."""
    name = model.removeprefix(PREFIX)
    return f"switchyard/{name}" if name in ROUTED else name


def gateway_problem(model: str, env: Mapping[str, str] = os.environ) -> str | None:
    """Why a model through the gateway can't be used, checked before a run starts, or None."""
    if not wire_name(model):
        return "a model through the gateway needs a name, such as switchyard:auto"
    if Gateway.from_env(env) is None:
        return "no gateway is configured, which needs SWITCHYARD_URL and SWITCHYARD_API_KEY"
    try:
        import pydantic_ai.models.anthropic  # noqa: F401
    except ImportError as e:
        return f"{type(e).__name__}: {e} (a model through the gateway needs `uv sync --extra models`)"
    return None


async def unreachable(env: Mapping[str, str] = os.environ) -> str | None:
    """Why the gateway can't take a run, found by asking it for its models, or None."""
    gateway = Gateway.from_env(env)
    if gateway is None:
        return "no gateway is configured, which needs SWITCHYARD_URL and SWITCHYARD_API_KEY"
    try:
        async with httpx.AsyncClient(timeout=CONTROL_TIMEOUT_SECONDS) as client:
            r = await client.get(f"{gateway.url}/v1/models", headers=gateway.auth)
    except httpx.HTTPError as e:
        return f"the gateway at {gateway.url} does not answer ({type(e).__name__})"
    if r.status_code in (401, 403):
        return f"the gateway at {gateway.url} refused our key ({r.status_code})"
    if r.status_code >= 400:
        return f"the gateway at {gateway.url} answered {r.status_code} when asked for its models"
    return None


# --- the calls ---------------------------------------------------------------

# The gateway's own headers of the answer a call is waiting for, which the
# HTTP client keeps in whatever dict the call set here, so calls made at the
# same time on one shared client never see each other's answers.
_answer: ContextVar[dict[str, str] | None] = ContextVar("lha_gateway_answer", default=None)
_providers: dict[Gateway, Any] = {}


async def _keep_headers(response: Any) -> None:
    seen = _answer.get()
    if seen is not None:
        seen.clear()
        seen.update(
            (k.lower(), v) for k, v in response.headers.items() if k.lower().startswith("x-switchyard-")
        )


@contextmanager
def answer_headers() -> Iterator[dict[str, str]]:
    """A dict that fills with the gateway's headers of the answer to the call made inside."""
    seen: dict[str, str] = {}
    token = _answer.set(seen)
    try:
        yield seen
    finally:
        _answer.reset(token)


def gateway_model(model: str, gateway: Gateway | None = None) -> Any:
    """A Pydantic AI model whose calls go to the gateway, on one HTTP client per process."""
    import httpx2
    from pydantic_ai.models.anthropic import AnthropicModel
    from pydantic_ai.providers.anthropic import AnthropicProvider

    gateway = gateway or Gateway.from_env()
    if gateway is None:
        raise ValueError("no gateway is configured, which needs SWITCHYARD_URL and SWITCHYARD_API_KEY")
    provider = _providers.get(gateway)
    if provider is None:
        client = httpx2.AsyncClient(
            timeout=httpx2.Timeout(CALL_TIMEOUT_SECONDS, connect=5.0),
            event_hooks={"response": [_keep_headers]},
        )
        provider = AnthropicProvider(base_url=gateway.url, api_key=gateway.key, http_client=client)
        _providers[gateway] = provider
    return AnthropicModel(wire_name(model), provider=provider)


def call_settings(
    settings: Mapping[str, Any] | None, session: str, task_type: str, max_tokens: int
) -> dict[str, Any]:
    """A call's model settings with what the gateway reads, which is the
    attempt's session, the run's lease, the task hint and a tag with the task
    type, so the gateway's ledger can tell the costs of our task types apart.

    The answer is capped at the share of the window our context packets leave
    for it, because the gateway reserves what an answer could cost at most
    before each call, and a cap far above any answer we ever get would tie up
    a lease's money in reservations that are never spent.
    """
    merged: dict[str, Any] = dict(settings or {})
    merged.setdefault("max_tokens", max_tokens)
    headers = {
        **merged.get("extra_headers", {}),
        "x-switchyard-session": session,
        "x-switchyard-task": TASK_HINT,
    }
    if lease := os.environ.get(LEASE_ENV):
        headers["x-switchyard-lease"] = lease
    merged["extra_headers"] = headers
    body = dict(merged.get("extra_body") or {})
    controls = dict(body.get("switchyard") or {})
    controls["tags"] = {**controls.get("tags", {}), "lha_task": task_type}
    body["switchyard"] = controls
    merged["extra_body"] = body
    return merged


def charged(seen: Mapping[str, str]) -> float | None:
    """What the gateway charged for a call, in US dollars, from its answer."""
    try:
        return float(seen["x-switchyard-cost-usd"])
    except (KeyError, ValueError):
        return None


# --- the run's lease and labels ---------------------------------------------


async def current_lease(conn: AsyncConnection, sid: UUID) -> str | None:
    """The lease the run's last start opened, unless it was closed since."""
    q = (
        select(events.c.kind, events.c.payload)
        .where(events.c.session_id == sid, events.c.kind.in_(("gateway_lease", "gateway_lease_closed")))
        .order_by(events.c.created_at.desc(), events.c.id.desc())
        .limit(1)
    )
    row = (await conn.execute(q)).first()
    if row is None or row.kind != "gateway_lease" or row.payload.get("state") != "active":
        return None
    return row.payload["id"]


async def start_run(engine: AsyncEngine, session: Row, seconds: float) -> None:
    """Open the run's lease with what is left of its budget, record it, and hand
    it to the workers this machine starts. A resumed run first closes the lease
    of its last start. When the gateway opens no lease the run still goes
    ahead, because its own budget still holds and the gateway's budgets too."""
    gateway = Gateway.from_env()
    if gateway is None:
        return
    async with engine.connect() as conn:
        spent = await crud.cost_usd(conn, session.id)
        previous = await current_lease(conn, session.id)
    if previous is not None:
        await finish_lease(engine, session.id, gateway, previous)
    left = (session.budget_usd if session.budget_usd is not None else DEFAULT_BUDGET_USD) - spent
    if left <= 0:
        return  # the budget is spent, and the leader ends the run at once
    body = {
        "max_usd": round(left, 6),
        "ttl_s": int(min(seconds + LEASE_MARGIN_SECONDS, MAX_LEASE_SECONDS)),
        "purpose": f"long-horizon-agents session {session.id} ({session.domain})",
        "on_exhausted": "error",
    }
    try:
        async with httpx.AsyncClient(timeout=CONTROL_TIMEOUT_SECONDS) as client:
            r = await client.post(f"{gateway.url}/v1/leases", json=body, headers=gateway.auth)
            r.raise_for_status()
            lease = r.json()
    except httpx.HTTPError as e:
        print(f"[supervisor] the gateway opened no lease ({_why(e)}), so the run spends without one")
        return
    payload = {k: lease.get(k) for k in ("id", "state", "max_usd", "expires_at", "on_exhausted")}
    async with engine.begin() as conn:
        await crud.log_event(conn, session.id, "supervisor", "gateway_lease", payload)
    if lease.get("state") == "active":
        os.environ[LEASE_ENV] = lease["id"]
        print(f"[supervisor] gateway {gateway.url}, lease {lease['id']} for up to ${left:.2f}")
    else:
        held = lease.get("id")
        print(f"[supervisor] the gateway holds lease {held} for approval, so the run spends without one")


async def adopt_lease(engine: AsyncEngine, sid: UUID) -> None:
    """Hand the run's lease to the workers a joining machine starts."""
    async with engine.connect() as conn:
        lease = await current_lease(conn, sid)
    if lease is not None:
        os.environ[LEASE_ENV] = lease


async def finish_lease(engine: AsyncEngine, sid: UUID, gateway: Gateway, lease: str) -> dict[str, Any] | None:
    """Close a lease and record the gateway's summary of what the run spent through it."""
    summary = None
    try:
        async with httpx.AsyncClient(timeout=CONTROL_TIMEOUT_SECONDS) as client:
            r = await client.post(f"{gateway.url}/v1/leases/{lease}/close", headers=gateway.auth)
            r.raise_for_status()
            summary = r.json().get("summary")
    except httpx.HTTPError as e:
        print(f"[supervisor] the gateway did not close lease {lease} ({_why(e)})")
    async with engine.begin() as conn:
        await crud.log_event(
            conn, sid, "supervisor", "gateway_lease_closed", {"id": lease, "summary": summary}
        )
    if os.environ.get(LEASE_ENV) == lease:
        del os.environ[LEASE_ENV]
    return summary


async def labels_for(conn: AsyncConnection, sid: UUID) -> list[dict[str, str]]:
    """A label for each call through the gateway, from the coordinator's decision about its attempt.

    Every call of an accepted attempt is labelled 'accept', because together
    they produced a result that passed the coordinator's checks. When the
    model's own output failed an attempt, only the last call, which gave that
    output, is labelled 'reject' with the reason, and calls of an attempt that
    failed for any other reason, or was never decided, get no label.
    """
    q = (
        select(events.c.task_id, events.c.attempt, events.c.kind, events.c.payload)
        .where(
            events.c.session_id == sid,
            events.c.kind.in_(("model_call", "decision")),
            events.c.task_id.is_not(None),
        )
        .order_by(events.c.created_at, events.c.id)
    )
    calls: dict[tuple[UUID, int], list[str]] = {}
    verdicts: dict[tuple[UUID, int], tuple[str, str]] = {}
    for task_id, attempt, kind, payload in (await conn.execute(q)).all():
        key = (task_id, attempt)
        if kind == "model_call":
            if request_id := (payload.get("gateway") or {}).get("request_id"):
                calls.setdefault(key, []).append(request_id)
        elif payload.get("action") in VERDICTS and key not in verdicts:
            verdicts[key] = (payload["action"], payload.get("reason") or "")
    labels = []
    for key, request_ids in calls.items():
        action, reason = verdicts.get(key, ("", ""))
        fault = reason.split(":", 1)[0]
        if action == "accept":
            labels += [_label(r, "accept", "lha.accepted") for r in request_ids]
        elif action in ("retry", "fail") and fault in MODEL_FAULTS:
            labels.append(_label(request_ids[-1], "reject", f"lha.{fault}"))
    return labels


def _label(request_id: str, label: str, reason: str) -> dict[str, str]:
    return {"request_id": request_id, "label": label, "source": "verifier", "reason": reason}


async def send_labels(gateway: Gateway, labels: list[dict[str, str]]) -> dict[str, int]:
    """Send the labels, a few at a time, and count what the gateway took."""
    counts = {"accept": 0, "reject": 0, "failed": 0}
    limit = asyncio.Semaphore(FEEDBACK_CONCURRENCY)

    async def send(client: httpx.AsyncClient, label: dict[str, str]) -> None:
        async with limit:
            try:
                r = await client.post(f"{gateway.url}/v1/feedback", json=label, headers=gateway.auth)
                r.raise_for_status()
                counts[label["label"]] += 1
            except httpx.HTTPError:
                counts["failed"] += 1

    async with httpx.AsyncClient(timeout=CONTROL_TIMEOUT_SECONDS) as client:
        await asyncio.gather(*(send(client, label) for label in labels))
    return counts


async def finish_run(engine: AsyncEngine, sid: UUID) -> None:
    """Label the run's calls and close its lease, once its supervisor has
    stopped every process, so nothing spends through the lease afterwards."""
    gateway = Gateway.from_env()
    if gateway is None:
        return
    async with engine.connect() as conn:
        labels = await labels_for(conn, sid)
        lease = await current_lease(conn, sid)
    counts = await send_labels(gateway, labels)
    async with engine.begin() as conn:
        await crud.log_event(conn, sid, "supervisor", "gateway_feedback", counts)
    line = f"[supervisor] labelled {counts['accept']} call(s) 'accept' and {counts['reject']} 'reject'"
    print(line + (f", and {counts['failed']} label(s) failed" if counts["failed"] else ""))
    if lease is not None:
        summary = await finish_lease(engine, sid, gateway, lease)
        if summary and summary.get("text"):
            print(f"[supervisor] the gateway counted {summary['text']} for lease {lease}")


def _why(e: httpx.HTTPError) -> str:
    if isinstance(e, httpx.HTTPStatusError):
        return f"{e.response.status_code}: {e.response.text[:200]}"
    return type(e).__name__
