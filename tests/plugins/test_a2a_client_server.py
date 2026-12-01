"""Exercise the outbound polling client against a loopback A2A server."""

import asyncio
import threading
from email.message import Message
from urllib.error import HTTPError

import pytest

from gateway.config import PlatformConfig
from gateway.platforms.event import MessageEvent
from plugins.platforms.a2a import adapter as module, protocol, tools


@pytest.mark.integration
def test_a2a_call_recovers_from_a_transient_poll_without_resubmitting(monkeypatch):
    monkeypatch.setenv("A2A_PORT", "0")
    monkeypatch.delenv("A2A_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("A2A_PEER_TOKENS", raising=False)
    monkeypatch.delenv("A2A_PUBLIC_URL", raising=False)
    adapter = module.A2AAdapter(PlatformConfig(enabled=True))
    post = tools._http_post_json
    requests: list[tuple[str, str | None]] = []
    accepted: dict = {}
    result_text = "exact result after a transient polling failure"

    async def run() -> None:
        release = asyncio.Event()
        completed = threading.Event()
        loop = asyncio.get_running_loop()

        async def handler(event: MessageEvent) -> None:
            await release.wait()
            await adapter.send(event.source.chat_id, result_text, reply_to=event.message_id, metadata={"notify": True})
            completed.set()

        def post_with_failed_poll(url: str, body: dict, headers: dict, timeout: int) -> dict:
            method = body["method"]
            task_id = body["params"].get("id")
            requests.append((method, task_id))
            if method == "SendMessage":
                response = post(url, body, headers, timeout)
                accepted.update(response["result"]["task"])
                return response
            if len(requests) == 2:
                loop.call_soon_threadsafe(release.set)
                raise HTTPError(url, 503, "temporary error", Message(), None)
            assert completed.wait(5), "the task did not finish between polls"
            return post(url, body, headers, timeout)

        monkeypatch.setattr(adapter, "handle_message", handler)
        monkeypatch.setattr(adapter, "_message_handler", handler)
        monkeypatch.setattr(tools, "_http_post_json", post_with_failed_poll)
        monkeypatch.setattr(tools, "_sleep", lambda seconds: None)
        assert await adapter.connect()
        try:
            server = adapter._httpd
            assert server is not None
            addr = f"http://127.0.0.1:{server.server_port}"
            monkeypatch.setattr(tools, "_configured_peers", lambda: {"peer": {"url": addr, "timeout": 8}})
            response = await asyncio.to_thread(tools.a2a_call, {"agent": "peer", "message": "one request"})
            task_id, context_id = accepted["id"], accepted["contextId"]
            assert accepted["status"]["state"] == protocol.STATE_WORKING
            assert response == f"[peer · context {context_id} · task {task_id} · completed]\n{result_text}"
            resumed = await asyncio.to_thread(tools.a2a_call, {"agent": "peer", "task_id": task_id})
            assert resumed == response
            assert requests == [("SendMessage", None), ("GetTask", task_id), ("GetTask", task_id), ("GetTask", task_id)]
        finally:
            release.set()
            await adapter.disconnect()

    asyncio.run(run())


def test_a2a_call_does_not_suggest_a_new_task_as_an_answer(monkeypatch):
    monkeypatch.setattr(tools, "_configured_peers", lambda: {"peer": {"url": "http://peer.invalid"}})
    monkeypatch.setattr(
        tools, "_send_task",
        lambda *args, **kwargs: ("Which file?", "ctx-1", protocol.STATE_INPUT_REQUIRED, "task-1"),
    )

    reply = tools.a2a_call({"agent": "peer", "task_id": "task-1"})

    assert "message.taskId 'task-1'" in reply
    assert "context_id alone starts a new task" in reply
