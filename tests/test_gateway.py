"""Runs through the Switchyard gateway, against a stand-in for it, so nothing leaves this machine."""

import asyncio
import importlib.util
import json
from uuid import uuid4

import httpx
import pytest
from pydantic import BaseModel

from lha import gateway as gw
from lha.config import DEFAULT_GATEWAY_MODEL, DEFAULT_REAL_MODEL, OUTPUT_RESERVE_SHARE
from lha.core.agent import AgentContext, Final, resolve_model, run_agent
from lha.core.context import pack
from lha.core.schemas import FactView, Pinned
from lha.db import crud
from lha.run import model_problem
from tests.conftest import new_session

needs_models = pytest.mark.skipif(
    importlib.util.find_spec("anthropic") is None, reason="a model through the gateway needs --extra models"
)
GATEWAY = {"SWITCHYARD_URL": "http://gateway.test/", "SWITCHYARD_API_KEY": "syk_test"}
REAL_CLIENT = httpx.AsyncClient


class Out(BaseModel):
    answer: int


def test_auto_goes_through_the_gateway_whenever_one_is_configured():
    assert resolve_model("auto", GATEWAY) == DEFAULT_GATEWAY_MODEL
    # The older setup, which pointed the Anthropic SDK at the gateway with a Switchyard key.
    older = {"ANTHROPIC_BASE_URL": "http://127.0.0.1:8088", "ANTHROPIC_API_KEY": "syk_test"}
    assert resolve_model("auto", older) == DEFAULT_GATEWAY_MODEL
    assert gw.Gateway.from_env(older) == gw.Gateway("http://127.0.0.1:8088", "syk_test")
    # A provider's own key, even with a base URL set, goes straight to the provider.
    direct = {"ANTHROPIC_BASE_URL": "http://elsewhere", "ANTHROPIC_API_KEY": "sk-ant-test"}
    assert resolve_model("auto", direct) == DEFAULT_REAL_MODEL
    assert resolve_model("fake", GATEWAY) == "fake"  # tests and CI ask by name
    assert "syk_test" not in repr(gw.Gateway.from_env(GATEWAY))  # the key never shows up in a log line


def test_the_gateways_own_models_have_short_names():
    assert gw.wire_name("switchyard:auto") == "switchyard/auto"
    assert gw.wire_name("switchyard:economy") == "switchyard/economy"
    assert gw.wire_name("switchyard:anthropic/claude-haiku-5-5") == "anthropic/claude-haiku-5-5"
    assert (
        gw.wire_name("switchyard:claude-sonnet-5-5") == "claude-sonnet-5-5"
    )  # an alias in the gateway's config


def test_a_model_through_the_gateway_needs_one_configured(monkeypatch):
    for name in ("SWITCHYARD_URL", "SWITCHYARD_API_KEY", "ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    assert "SWITCHYARD_URL" in model_problem("switchyard:auto")
    assert "needs a name" in gw.gateway_problem("switchyard:", GATEWAY)


async def test_the_check_before_a_run_finds_a_gateway_that_is_down_or_refuses_the_key(monkeypatch):
    _mock_http(monkeypatch, lambda request: httpx.Response(200, json={"data": []}))
    assert await gw.unreachable(GATEWAY) is None
    _mock_http(monkeypatch, lambda request: httpx.Response(401, json={"error": "invalid API key"}))
    assert "refused our key" in await gw.unreachable(GATEWAY)

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    _mock_http(monkeypatch, down)
    assert "does not answer" in await gw.unreachable(GATEWAY)


# --- the calls ---------------------------------------------------------------


def _context(model: str, attempt: int = 2) -> tuple[AgentContext, list]:
    pinned = Pinned(goal="count", task_type="t", task_key="t:1", attempt=attempt, input={"n": 1})
    facts = [FactView(id="f1", subject="thing:1", key="count", value=3, status="observed")]
    logged: list[tuple[str, dict]] = []

    async def log(kind: str, payload: dict):
        logged.append((kind, payload))
        return uuid4()

    ctx = AgentContext(
        seed=1, task_id=uuid4(), task_key="t:1", task_type="count_things", attempt=attempt,
        packet=pack(pinned, facts, [], []), tools=None, log=log, model=model,
    )  # fmt: skip
    return ctx, logged


def _gateway_answer(body: dict, request_id: str, served_by: str, cost: str):
    """An answer in the Anthropic Messages format, with the gateway's own headers."""
    import httpx2

    output = next((t["name"] for t in body.get("tools", []) if t["name"] == "final_result"), None)
    if output:
        content = [{"type": "tool_use", "id": "toolu_1", "name": output, "input": {"answer": 3}}]
    else:
        content = [{"type": "text", "text": '{"answer": 3}'}]
    message = {
        "id": "msg_1", "type": "message", "role": "assistant", "model": served_by, "content": content,
        "stop_reason": "tool_use" if output else "end_turn", "stop_sequence": None,
        "usage": {"input_tokens": 120, "output_tokens": 9},
    }  # fmt: skip
    headers = {
        "x-switchyard-request-id": request_id,
        "x-switchyard-model": served_by,
        "x-switchyard-cost-usd": cost,
    }
    return httpx2.Response(200, json=message, headers=headers)


def _use_stand_in(monkeypatch, handler) -> None:
    """Point the gateway's client at a handler in this process, with the same header hook a real one has."""
    import httpx2
    from pydantic_ai.providers.anthropic import AnthropicProvider

    for name, value in GATEWAY.items():
        monkeypatch.setenv(name, value)
    gateway = gw.Gateway.from_env()
    client = httpx2.AsyncClient(
        transport=httpx2.MockTransport(handler), event_hooks={"response": [gw._keep_headers]}
    )
    provider = AnthropicProvider(base_url=gateway.url, api_key=gateway.key, http_client=client)
    monkeypatch.setitem(gw._providers, gateway, provider)


@needs_models
async def test_a_call_through_the_gateway_carries_its_session_and_lease_and_costs_what_was_charged(
    monkeypatch,
):
    requests = []

    def handler(request):
        requests.append(request)
        return _gateway_answer(
            json.loads(request.content), "req_1", "anthropic/claude-haiku-5-5", "0.001234567"
        )

    _use_stand_in(monkeypatch, handler)
    monkeypatch.setenv(gw.LEASE_ENV, "lease_1")
    ctx, logged = _context("switchyard:auto")
    out = await run_agent(ctx, Out, lambda packet, results: Final({"answer": -1}), lambda output: None)

    assert out == Out(answer=3)
    sent = requests[0]
    assert sent.url.path == "/v1/messages"
    assert sent.headers["x-switchyard-session"] == f"lha-{ctx.task_id}-2"
    assert sent.headers["x-switchyard-lease"] == "lease_1"
    assert sent.headers["x-switchyard-task"] == "tool_step"
    body = json.loads(sent.content)
    assert body["model"] == "switchyard/auto"
    assert body["switchyard"] == {"tags": {"lha_task": "count_things"}}
    # The answer is capped at the room a packet leaves for it, so the lease reserves what it can cost.
    assert body["max_tokens"] == int(ctx.window * OUTPUT_RESERVE_SHARE)
    kind, payload = logged[-1]
    assert kind == "model_call" and payload["final"] is True
    # The cost is what the gateway charged, not a guess from a price list.
    assert payload["cost_usd"] == pytest.approx(0.001234567)
    assert payload["gateway"] == {"request_id": "req_1", "model": "anthropic/claude-haiku-5-5"}


@needs_models
async def test_calls_at_the_same_time_each_keep_their_own_answer(monkeypatch):
    async def handler(request):
        session = request.headers["x-switchyard-session"]
        await asyncio.sleep(0.05 if session.endswith("-2") else 0.0)  # answers come back out of order
        return _gateway_answer(
            json.loads(request.content), f"req-{session}", "anthropic/claude-haiku-5-5", "0.01"
        )

    _use_stand_in(monkeypatch, handler)
    runs = [_context("switchyard:anthropic/claude-haiku-5-5", attempt=1 + i % 2) for i in range(4)]
    policy = lambda packet, results: Final({"answer": -1})  # noqa: E731
    await asyncio.gather(*(run_agent(ctx, Out, policy, lambda output: None) for ctx, _ in runs))
    for ctx, logged in runs:
        assert logged[-1][1]["gateway"]["request_id"] == f"req-lha-{ctx.task_id}-{ctx.attempt}"


# --- the run's lease and labels ---------------------------------------------


async def _call(engine, sid, task_id, attempt, request_id, cost=0.25):
    payload = {"final": True, "cost_usd": cost}
    if request_id is not None:
        payload["gateway"] = {"request_id": request_id, "model": "anthropic/claude-haiku-5-5"}
    async with engine.begin() as conn:
        await crud.log_event(conn, sid, "worker", "model_call", payload, task_id, attempt)


async def _decide(engine, sid, task_id, attempt, action, reason=""):
    async with engine.begin() as conn:
        payload = {"action": action, "reason": reason, "task_key": "t"}
        await crud.log_event(conn, sid, "coordinator", "decision", payload, task_id, attempt)


def _label(request_id: str, verdict: str, reason: str) -> dict[str, str]:
    return {"request_id": request_id, "label": verdict, "source": "verifier", "reason": reason}


async def test_labels_follow_what_the_coordinator_decided_about_each_attempt(engine):
    sid = await new_session(engine, model="switchyard:auto")
    accepted, retried, refused, direct, in_flight = (uuid4() for _ in range(5))
    await _call(engine, sid, accepted, 1, "a1")
    await _call(engine, sid, accepted, 1, "a2")
    await _decide(engine, sid, accepted, 1, "accept")
    await _call(engine, sid, retried, 1, "r1")
    await _call(engine, sid, retried, 1, "r2")
    await _decide(engine, sid, retried, 1, "retry", "invalid_output: 1 validation error")
    await _call(engine, sid, retried, 2, "r3")
    await _decide(
        engine, sid, retried, 2, "fail", "timeout: the host did not answer"
    )  # not the model's doing
    await _call(engine, sid, refused, 1, "f1")
    await _decide(engine, sid, refused, 1, "fail", "rejected: cites a call that never happened")
    await _decide(engine, sid, refused, 1, "replan", "a new round")  # a later decision on the same attempt
    await _call(engine, sid, direct, 1, None)  # a call that did not go through the gateway
    await _decide(engine, sid, direct, 1, "accept")
    await _call(engine, sid, in_flight, 1, "o1")  # an attempt not decided yet

    async with engine.connect() as conn:
        labels = await gw.labels_for(conn, sid)
    assert labels == [
        _label("a1", "accept", "lha.accepted"),
        _label("a2", "accept", "lha.accepted"),
        _label("r2", "reject", "lha.invalid_output"),
        _label("f1", "reject", "lha.rejected"),
    ]


async def test_a_run_opens_its_lease_with_what_is_left_and_closes_it_after_its_labels(engine, monkeypatch):
    for name, value in GATEWAY.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv(gw.LEASE_ENV, raising=False)
    sid = await new_session(engine, model="switchyard:auto", budget_usd=2.0)
    task = uuid4()
    await _call(engine, sid, task, 1, "a1", cost=0.5)  # spent before this start
    seen: list[tuple[str, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else {}
        seen.append((request.url.path, body))
        assert request.headers["authorization"] == "Bearer syk_test"
        if request.url.path == "/v1/leases":
            lease = f"lease_{sum(path == '/v1/leases' for path, _ in seen)}"
            return httpx.Response(200, json={"id": lease, "state": "active", "max_usd": body["max_usd"]})
        if request.url.path.endswith("/close"):
            summary = {"spent_usd": 0.5, "requests": 1, "text": "$0.50 across 1 calls, 0% local"}
            return httpx.Response(200, json={"state": "closed", "summary": summary})
        return httpx.Response(200, json={"object": "switchyard.feedback"})

    _mock_http(monkeypatch, handler)
    async with engine.connect() as conn:
        session = await crud.get_session(conn, sid)
    await gw.start_run(engine, session, 600)
    path, body = seen[0]
    assert path == "/v1/leases"
    assert body["max_usd"] == pytest.approx(1.5) and body["ttl_s"] == 600 + gw.LEASE_MARGIN_SECONDS
    assert body["on_exhausted"] == "error" and str(sid) in body["purpose"]
    assert gw.os.environ[gw.LEASE_ENV] == "lease_1"

    # A resume closes the lease of the last start before it opens its own.
    await gw.start_run(engine, session, 600)
    assert [path for path, _ in seen[1:]] == ["/v1/leases/lease_1/close", "/v1/leases"]
    assert gw.os.environ[gw.LEASE_ENV] == "lease_2"

    await _decide(engine, sid, task, 1, "accept")
    await gw.finish_run(engine, sid)
    assert seen[3] == ("/v1/feedback", _label("a1", "accept", "lha.accepted"))
    assert seen[4][0] == "/v1/leases/lease_2/close"
    assert gw.LEASE_ENV not in gw.os.environ
    async with engine.connect() as conn:
        assert await gw.current_lease(conn, sid) is None


async def test_a_run_goes_ahead_without_a_lease_when_the_gateway_opens_none(engine, monkeypatch, capsys):
    for name, value in GATEWAY.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv(gw.LEASE_ENV, raising=False)
    sid = await new_session(engine, model="switchyard:auto", budget_usd=1.0)
    _mock_http(
        monkeypatch, lambda request: httpx.Response(403, json={"error": "this key lacks the leases scope"})
    )
    async with engine.connect() as conn:
        session = await crud.get_session(conn, sid)
    await gw.start_run(engine, session, 600)
    assert gw.LEASE_ENV not in gw.os.environ
    assert "spends without one" in capsys.readouterr().out


def _mock_http(monkeypatch, handler) -> None:
    """Every httpx client the gateway module opens answers from the handler."""
    monkeypatch.setattr(
        gw.httpx, "AsyncClient", lambda **kw: REAL_CLIENT(transport=httpx.MockTransport(handler), **kw)
    )
