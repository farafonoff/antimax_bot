"""MAX->TG video fetch, driven by frames from a real capture (max-reverse/captures)."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import web
from pymax.protocol.enums import Opcode
from pymax.types import VideoAttachment

from app.max_client import _download_max_video, _resolve_max_video_url

CAPTURE = Path(__file__).parent / "fixtures" / "video_play_capture.json"


@pytest.fixture
def capture():
    return json.loads(CAPTURE.read_text())


@pytest.fixture
async def video_server():
    async def handler(_):
        return web.Response(body=b"MP4DATA")

    app = web.Application()
    app.router.add_get("/v.mp4", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}/v.mp4"
    await runner.cleanup()


def _attach(capture):
    req = capture["request"]
    return VideoAttachment.model_validate({
        "_type": "VIDEO", "videoId": req["videoId"], "token": req["token"], "videoType": 0,
        "width": 720, "height": 1280, "duration": 1000, "thumbnail": "https://t/x.jpg",
    })


async def test_request_matches_capture_and_url_resolved(capture, video_server):
    calls = []

    async def invoke(opcode, payload, **kw):
        calls.append((opcode, payload))
        resp = dict(capture["response"], MP4_720=video_server)
        return SimpleNamespace(payload=resp)

    ctx = SimpleNamespace(max_client=SimpleNamespace(_app=SimpleNamespace(invoke=invoke)))
    req = capture["request"]
    url = await _resolve_max_video_url(ctx, req["chatId"], req["messageId"], _attach(capture))

    assert url == video_server
    assert await _download_max_video(url, 1) == b"MP4DATA"
    assert calls == [(Opcode.VIDEO_PLAY, req)]  # same keys/values the web client sent


async def test_falls_back_to_pymax_lookup_then_none(capture, video_server):
    async def boom(*a, **k):
        raise RuntimeError("rejected")

    async def get_video_by_id(chat_id, message_id, video_id):
        return SimpleNamespace(url=video_server)

    client = SimpleNamespace(_app=SimpleNamespace(invoke=boom), get_video_by_id=get_video_by_id)
    ctx = SimpleNamespace(max_client=client)
    assert await _resolve_max_video_url(ctx, 1, 2, _attach(capture)) == video_server

    client.get_video_by_id = boom
    assert await _resolve_max_video_url(ctx, 1, 2, _attach(capture)) is None
