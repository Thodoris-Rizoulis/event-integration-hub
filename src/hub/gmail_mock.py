"""Gmail-shaped mock: the subset of the Gmail REST API (v1) that an incremental sync uses.

    GET /gmail/v1/users/{user}/profile                       -> {emailAddress, messagesTotal, historyId}
    GET /gmail/v1/users/{user}/history?startHistoryId=...     -> {history: [{id, messagesAdded: [...]}], historyId,
                                                                  nextPageToken?}; 404 if startHistoryId has expired
    GET /gmail/v1/users/{user}/messages?pageToken=...         -> {messages: [{id, threadId}], nextPageToken?}
    GET /gmail/v1/users/{user}/messages/{id}?format=metadata  -> {id, threadId, labelIds, snippet, internalDate,
                                                                  payload: {headers: [{name, value}]}}; 404 if deleted

Admin (not Gmail): POST /admin/messages (new mail), DELETE /admin/messages/{id}, POST /admin/expire-history,
POST /admin/faults {latency_ms, failure_rate}, GET /admin/stats. No auth: the real API needs OAuth, which this
project does not implement. State is in memory: single replica.
"""

import asyncio
import base64
import os
import random
import time
from dataclasses import dataclass, field
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel


class NewMessage(BaseModel):
    sender: str = "alice@example.com"
    subject: str = "Hello"
    thread_id: str | None = None
    count: int = 1


class Faults(BaseModel):
    latency_ms: int = 0
    failure_rate: float = 0.0  # share of requests answered 503


@dataclass
class GmailState:
    faults: Faults
    email: str = "demo@example.com"
    # Start from the clock, so a restarted mock never hands out a historyId a poller has already passed
    # (real Gmail history ids only grow).
    history_id: int = field(default_factory=lambda: int(time.time()))
    oldest_history_id: int = 1  # history before this is gone (startHistoryId older -> 404)
    next_message: int = field(default_factory=lambda: time.time_ns() // 1000)
    messages: dict[str, dict[str, Any]] = field(default_factory=dict)
    history: list[dict[str, Any]] = field(default_factory=list)
    requests: int = 0
    gets_in_flight: int = 0
    max_gets_in_flight: int = 0


def _token(n: int) -> str:
    return base64.urlsafe_b64encode(str(n).encode()).decode()


def _untoken(token: str | None) -> int:
    if not token:
        return 0
    try:
        return int(base64.urlsafe_b64decode(token.encode()).decode())
    except ValueError:
        raise HTTPException(400, "invalid pageToken") from None


def create_app(faults: Faults | None = None) -> FastAPI:
    app = FastAPI(title="mock Gmail API")
    state = GmailState(
        faults=faults
        or Faults(
            latency_ms=int(os.getenv("GMAIL_LATENCY_MS", "0")),
            failure_rate=float(os.getenv("GMAIL_FAILURE_RATE", "0")),
        )
    )
    app.state.gmail = state

    async def fault() -> None:
        state.requests += 1
        if state.faults.latency_ms:
            await asyncio.sleep(state.faults.latency_ms / 1000)
        if state.faults.failure_rate and random.random() < state.faults.failure_rate:
            raise HTTPException(503, "backend error (injected)")

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/gmail/v1/users/{user}/profile")
    async def profile(user: str) -> dict:
        await fault()
        return {"emailAddress": state.email, "messagesTotal": len(state.messages),
                "historyId": str(state.history_id)}

    @app.get("/gmail/v1/users/{user}/history")
    async def history(user: str, startHistoryId: int, maxResults: int = Query(100, le=500),
                      pageToken: str | None = None, historyTypes: str | None = None) -> dict:
        await fault()
        if startHistoryId < state.oldest_history_id - 1:
            raise HTTPException(404, "Requested entity was not found.")  # what Gmail answers for an expired id
        after = max(startHistoryId, _untoken(pageToken))
        records = [h for h in state.history if h["id"] > after]
        page = records[:maxResults]
        out: dict[str, Any] = {
            "history": [{"id": str(h["id"]), "messages": [h["message"]], "messagesAdded": [{"message": h["message"]}]}
                        for h in page],
            "historyId": str(state.history_id),
        }
        if len(records) > maxResults:
            out["nextPageToken"] = _token(page[-1]["id"])
        return out

    @app.get("/gmail/v1/users/{user}/messages")
    async def list_messages(user: str, maxResults: int = Query(100, le=500), pageToken: str | None = None) -> dict:
        await fault()
        ids = list(reversed(state.messages))  # newest first, like Gmail
        start = _untoken(pageToken)
        page = ids[start : start + maxResults]
        out: dict[str, Any] = {
            "messages": [{"id": i, "threadId": state.messages[i]["threadId"]} for i in page],
            "resultSizeEstimate": len(ids),
        }
        if start + maxResults < len(ids):
            out["nextPageToken"] = _token(start + maxResults)
        return out

    @app.get("/gmail/v1/users/{user}/messages/{message_id}")
    async def get_message(user: str, message_id: str, format: str = "full") -> dict:
        state.gets_in_flight += 1
        state.max_gets_in_flight = max(state.max_gets_in_flight, state.gets_in_flight)
        try:
            await fault()
            await asyncio.sleep(0)  # let concurrent requests overlap, so max_gets_in_flight is meaningful
            if message_id not in state.messages:
                raise HTTPException(404, "Requested entity was not found.")
            return state.messages[message_id]
        finally:
            state.gets_in_flight -= 1

    # --- admin ---------------------------------------------------------------------------------------------------

    @app.post("/admin/messages")
    async def add_messages(new: NewMessage) -> dict:
        created = []
        for i in range(new.count):
            state.next_message += 1
            state.history_id += 1
            msg_id = f"{state.next_message:016x}"
            thread_id = new.thread_id or msg_id
            subject = new.subject if new.count == 1 else f"{new.subject} #{i + 1}"
            state.messages[msg_id] = {
                "id": msg_id,
                "threadId": thread_id,
                "labelIds": ["INBOX", "UNREAD"],
                "snippet": f"{subject} ...",
                "historyId": str(state.history_id),
                "internalDate": str(int(time.time() * 1000)),
                "payload": {"headers": [{"name": "From", "value": new.sender},
                                        {"name": "Subject", "value": subject}]},
            }
            state.history.append({"id": state.history_id,
                                  "message": {"id": msg_id, "threadId": thread_id, "labelIds": ["INBOX", "UNREAD"]}})
            created.append({"id": msg_id, "threadId": thread_id})
        return {"messages": created, "historyId": str(state.history_id)}

    @app.delete("/admin/messages/{message_id}")
    async def delete_message(message_id: str) -> dict:
        state.messages.pop(message_id, None)
        return {"deleted": message_id}

    @app.post("/admin/expire-history")
    async def expire_history() -> dict:
        state.oldest_history_id = state.history_id + 1
        state.history.clear()
        return {"oldest_history_id": state.oldest_history_id}

    @app.post("/admin/faults")
    async def set_faults(faults: Faults) -> dict:
        state.faults = faults
        return faults.model_dump()

    @app.get("/admin/stats")
    async def stats() -> dict:
        return {"requests": state.requests, "messages": len(state.messages), "historyId": state.history_id,
                "max_gets_in_flight": state.max_gets_in_flight, "faults": state.faults.model_dump()}

    return app


app = create_app()
