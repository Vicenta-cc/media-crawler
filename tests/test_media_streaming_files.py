"""Synthetic streams must reach disk without an aggregate response body."""
import asyncio
from contextlib import asynccontextmanager
import hashlib

import httpx
import pytest

from media_platform.douyin import client as dy
from media_platform.xhs import client as xhs


class Body(httpx.AsyncByteStream):
    def __init__(self, fail=None):
        self.fail = fail
        self.closed = False
    async def __aiter__(self):
        for _ in range(64):
            yield b'x' * 65536
        if self.fail:
            raise self.fail
    async def aclose(self):
        self.closed = True


@asynccontextmanager
async def slot(*args, **kwargs):
    yield 0


@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['dy', 'xhs'])
@pytest.mark.parametrize('failure', [None, asyncio.CancelledError, httpx.ReadTimeout])
async def test_media_streams_to_atomic_file(monkeypatch, tmp_path, platform, failure):
    module = dy if platform == 'dy' else xhs
    body = Body(failure('fixture') if failure else None)
    def handler(request):
        return httpx.Response(200, headers={'Content-Type': 'video/mp4'}, stream=body)
    monkeypatch.setattr(module, 'make_async_client', lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    client_type = dy.DouYinClient if platform == 'dy' else xhs.XiaoHongShuClient
    client = client_type(headers={}, playwright_page=None, cookie_dict={})
    client._persistent_gate = type('Gate', (), {'slot': staticmethod(slot)})()
    target = tmp_path / 'video.mp4'
    target.write_bytes(b'old-valid-file')
    method = client.get_aweme_media if platform == 'dy' else client.get_note_media
    kwargs = {'raise_on_error': True} if platform == 'dy' else {}
    if failure is asyncio.CancelledError:
        with pytest.raises(asyncio.CancelledError):
            await method('https://fixture.invalid/video', target, **kwargs)
    elif failure:
        if platform == 'dy':
            with pytest.raises(dy.MediaDownloadError):
                await method('https://fixture.invalid/video', target, **kwargs)
        else:
            assert await method('https://fixture.invalid/video', target, **kwargs) is None
    else:
        assert await method('https://fixture.invalid/video', target, **kwargs) == target
        with target.open('rb') as stream:
            assert hashlib.file_digest(stream, 'sha256').hexdigest() == hashlib.sha256(b'x' * (64 * 65536)).hexdigest()
    if failure:
        assert target.read_bytes() == b'old-valid-file'
    assert body.closed
    assert not list(tmp_path.glob("*.partial"))
    assert not list(tmp_path.glob(".*.partial"))

@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['dy', 'xhs'])
async def test_transport_never_calls_full_response_aread(monkeypatch, tmp_path, platform):
    import inspect
    module = dy if platform == 'dy' else xhs
    body = Body()
    monkeypatch.setattr(module, 'make_async_client', lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, headers={'Content-Type': 'video/mp4'}, stream=body))))
    async def forbidden(self):
        raise AssertionError('whole-response aread is forbidden for media')
    monkeypatch.setattr(httpx.Response, 'aread', forbidden)
    cls = dy.DouYinClient if platform == 'dy' else xhs.XiaoHongShuClient
    client = cls(headers={}, playwright_page=None, cookie_dict={})
    client._persistent_gate = type('Gate', (), {'slot': staticmethod(slot)})()
    method = client.get_aweme_media if platform == 'dy' else client.get_note_media
    args = [tmp_path / 'media'] if 'output_path' in inspect.signature(method).parameters else []
    await method('https://fixture.invalid/video', *args)
    assert body.closed

@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['dy', 'xhs'])
@pytest.mark.parametrize('failure', ['truncated', 'disk'])
async def test_failed_file_is_never_published(monkeypatch, tmp_path, platform, failure):
    module = dy if platform == 'dy' else xhs
    body = Body()
    monkeypatch.setattr(module, 'make_async_client', lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, headers={'Content-Type': 'video/mp4', 'Content-Length': str(64 * 65536 + 1)}, stream=body))))
    cls = dy.DouYinClient if platform == 'dy' else xhs.XiaoHongShuClient
    client = cls(headers={}, playwright_page=None, cookie_dict={})
    client._persistent_gate = type('Gate', (), {'slot': staticmethod(slot)})()
    method = client.get_aweme_media if platform == 'dy' else client.get_note_media
    target = tmp_path / 'media'
    if failure == 'disk':
        original = module.tempfile.NamedTemporaryFile
        def broken_file(**kwargs):
            result = original(**kwargs)
            def write(chunk):
                raise OSError('synthetic disk full')
            result.write = write
            return result
        monkeypatch.setattr(module.tempfile, 'NamedTemporaryFile', broken_file)
        with pytest.raises(OSError, match='disk full'):
            await method('https://fixture.invalid/video', target)
    else:
        assert await method('https://fixture.invalid/video', target) is None
    assert not target.exists()
    assert not list(tmp_path.glob('.*.partial'))
    assert body.closed

@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['dy', 'xhs'])
async def test_disk_writes_are_bounded_and_final_file_stays_private(monkeypatch, tmp_path, platform):
    module = dy if platform == 'dy' else xhs
    target = tmp_path / 'media'
    target.write_bytes(b'previous')
    writes = []
    original = module.tempfile.NamedTemporaryFile
    def monitored_file(**kwargs):
        result = original(**kwargs)
        write = result.write
        def monitored(chunk):
            assert len(chunk) <= 65536
            assert target.read_bytes() == b'previous'
            writes.append(len(chunk))
            return write(chunk)
        result.write = monitored
        return result
    monkeypatch.setattr(module.tempfile, 'NamedTemporaryFile', monitored_file)
    monkeypatch.setattr(module, 'make_async_client', lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, headers={'Content-Type': 'video/mp4'}, stream=Body()))))
    cls = dy.DouYinClient if platform == 'dy' else xhs.XiaoHongShuClient
    client = cls(headers={}, playwright_page=None, cookie_dict={})
    client._persistent_gate = type('Gate', (), {'slot': staticmethod(slot)})()
    method = client.get_aweme_media if platform == 'dy' else client.get_note_media
    assert await method('https://fixture.invalid/video', target) == target
    assert writes == [65536] * 64
    assert target.stat().st_size == 64 * 65536

@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['dy', 'xhs'])
@pytest.mark.parametrize('repeat_cancel', [False, True])
async def test_slow_disk_does_not_block_cancel_or_outlive_cleanup(monkeypatch, tmp_path, platform, repeat_cancel):
    import time
    module = dy if platform == 'dy' else xhs
    events = []
    original = module.tempfile.NamedTemporaryFile
    def slow_file(**kwargs):
        result = original(**kwargs)
        write = result.write
        def slow_write(chunk):
            events.append('write-start')
            time.sleep(.05)
            assert not result.closed, 'cleanup must wait for the in-flight write'
            written = write(chunk)
            events.append('write-finished')
            return written
        result.write = slow_write
        return result
    class FourChunks(httpx.AsyncByteStream):
        async def __aiter__(self):
            for _ in range(4):
                yield b'x' * 65536
        async def aclose(self):
            events.append('body-closed')
    monkeypatch.setattr(module.tempfile, 'NamedTemporaryFile', slow_file)
    monkeypatch.setattr(module, 'make_async_client', lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, headers={'Content-Type': 'video/mp4'}, stream=FourChunks()))))
    cls = dy.DouYinClient if platform == 'dy' else xhs.XiaoHongShuClient
    client = cls(headers={}, playwright_page=None, cookie_dict={})
    client._persistent_gate = type('Gate', (), {'slot': staticmethod(slot)})()
    method = client.get_aweme_media if platform == 'dy' else client.get_note_media
    target = tmp_path / 'media'
    start = time.monotonic()
    task = asyncio.create_task(method('https://fixture.invalid/video', target))
    def cancel():
        events.append('cancel')
        task.cancel()
    timer = asyncio.get_running_loop().call_later(.02, cancel)
    second_timer = asyncio.get_running_loop().call_later(.03, cancel) if repeat_cancel else None
    try:
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        timer.cancel()
        if second_timer is not None:
            second_timer.cancel()
    assert time.monotonic() - start < .15
    assert events.count('write-start') == 1
    assert events.index('cancel') < events.index('write-finished') < events.index('body-closed')
    assert not target.exists()
    assert not list(tmp_path.glob('.*.partial'))
    snapshot = list(events)
    await asyncio.sleep(.06)
    assert events == snapshot, 'no background write may survive cleanup'

@pytest.mark.asyncio
async def test_partial_unlink_failure_does_not_skip_trial_release(monkeypatch, tmp_path):
    from pathlib import Path
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock
    client = dy.DouYinClient(headers={}, playwright_page=None, cookie_dict={})
    trial = SimpleNamespace(begin_media=Mock(return_value='token'), media_timeout=Mock(return_value=4), finish_media=Mock())
    client._bound_proxy_session = SimpleNamespace(trial_limits=trial, authority=None)
    client._send = AsyncMock(return_value=httpx.Response(500, request=httpx.Request('GET', 'https://fixture.invalid/media')))
    unlink = Path.unlink
    def denied(path, *args, **kwargs):
        if path.name.endswith('.partial'):
            raise PermissionError('synthetic cleanup failure')
        return unlink(path, *args, **kwargs)
    monkeypatch.setattr(Path, 'unlink', denied)
    with pytest.raises(PermissionError, match='cleanup failure'):
        await client.get_aweme_media('https://fixture.invalid/media', tmp_path / 'media', raise_on_error=True)
    trial.finish_media.assert_called_once_with('token')
    assert not (tmp_path / 'media').exists()
