"""Tests for the SMB provider's testable core — the settle debouncer, the
CHANGE_NOTIFY action classification, and UNC path building. The live SMB
connection + CHANGE_NOTIFY loop + file I/O are exercised by the .159 E2E.
"""

import asyncio
import io
from types import SimpleNamespace

import pytest
from smbprotocol.change_notify import FileAction
from smbprotocol.exceptions import SMBOSError, SMBResponseException
from smbprotocol.header import SMB2HeaderResponse

from renfield_mcp_filesystem.config import SmbRoot
from renfield_mcp_filesystem.providers.base import FileBusy, FileInfo
from renfield_mcp_filesystem.providers.smb import (
    SettleDebouncer,
    SmbProvider,
    _unc,
    classify_action,
)


def _smb_provider():
    return SmbProvider(
        SmbRoot(
            name="r", server="nas", share="Docs", path="incomming",
            username_env="U", password_env="P",
        )
    )


@pytest.mark.asyncio
async def test_rename_within_processed_rejects_bad_names():
    # The bare-name guard raises BEFORE any smbclient I/O (I/O is E2E-only).
    p = _smb_provider()
    with pytest.raises(ValueError):
        await p.rename_within_processed("../escape.pdf", "ok.pdf")
    with pytest.raises(ValueError):
        await p.rename_within_processed("ok.pdf", "sub/dir.pdf")


def test_classify_action():
    assert classify_action(FileAction.FILE_ACTION_ADDED) == "change"
    assert classify_action(FileAction.FILE_ACTION_MODIFIED) == "change"
    assert classify_action(FileAction.FILE_ACTION_RENAMED_NEW_NAME) == "change"
    assert classify_action(FileAction.FILE_ACTION_REMOVED) == "remove"
    assert classify_action(FileAction.FILE_ACTION_REMOVED_BY_DELETE) == "remove"
    assert classify_action(FileAction.FILE_ACTION_RENAMED_OLD_NAME) == "remove"
    assert classify_action(FileAction.FILE_ACTION_ADDED_STREAM) == "ignore"


def test_unc_building():
    assert _unc("nas", "Docs") == r"\\nas\Docs"
    assert _unc("nas", "Docs", "Inbox") == r"\\nas\Docs\Inbox"
    assert _unc("nas", "Docs", "Inbox", "a.pdf") == r"\\nas\Docs\Inbox\a.pdf"
    # empty / slash-only parts skipped; slashes normalised to backslashes
    assert _unc("nas", "Docs", "", "a.pdf") == r"\\nas\Docs\a.pdf"
    assert _unc("nas", "Docs", "sub/dir") == r"\\nas\Docs\sub\dir"


@pytest.mark.asyncio
async def test_debouncer_emits_after_settle():
    emitted = []
    d = SettleDebouncer(0.02, emitted.append)
    d.on_change("a.pdf")
    assert emitted == []  # not yet
    await asyncio.sleep(0.05)
    assert emitted == ["a.pdf"]


@pytest.mark.asyncio
async def test_debouncer_coalesces_rapid_changes():
    emitted = []
    d = SettleDebouncer(0.03, emitted.append)
    for _ in range(5):
        d.on_change("a.pdf")  # re-arm each time (still being written)
        await asyncio.sleep(0.01)
    assert emitted == []  # never quiet for a full settle window yet
    await asyncio.sleep(0.05)
    assert emitted == ["a.pdf"]  # exactly one emit after it goes quiet


@pytest.mark.asyncio
async def test_debouncer_remove_cancels():
    emitted = []
    d = SettleDebouncer(0.02, emitted.append)
    d.on_change("a.pdf")
    d.on_remove("a.pdf")
    await asyncio.sleep(0.05)
    assert emitted == []


@pytest.mark.asyncio
async def test_debouncer_independent_files():
    emitted = []
    d = SettleDebouncer(0.02, emitted.append)
    d.on_change("a.pdf")
    d.on_change("b.pdf")
    await asyncio.sleep(0.05)
    assert sorted(emitted) == ["a.pdf", "b.pdf"]


@pytest.mark.asyncio
async def test_debouncer_cancel_all():
    emitted = []
    d = SettleDebouncer(0.02, emitted.append)
    d.on_change("a.pdf")
    d.cancel_all()
    await asyncio.sleep(0.05)
    assert emitted == []


def test_reconnect_delay_backoff():
    from renfield_mcp_filesystem.providers.smb import reconnect_delay
    assert reconnect_delay(0, base=2, cap=60) == 2
    assert reconnect_delay(1, base=2, cap=60) == 4
    assert reconnect_delay(2, base=2, cap=60) == 8
    assert reconnect_delay(10, base=2, cap=60) == 60  # capped


def test_smb_last_error_default():
    from renfield_mcp_filesystem.config import SmbRoot
    from renfield_mcp_filesystem.providers.smb import SmbProvider
    p = SmbProvider(SmbRoot(name="r", server="nas", share="S",
                            username_env="U", password_env="P"))
    assert p.last_error is None and p.connected is False


# -- files in use, and events that were lost --


@pytest.fixture
def smb(monkeypatch):
    monkeypatch.setenv("U", "u")
    monkeypatch.setenv("P", "p")
    provider = _smb_provider()
    provider._reconnect_base = 0.001
    return provider


@pytest.mark.asyncio
async def test_read_is_shared_with_other_readers(smb, monkeypatch):
    asked = {}

    def open_file(path, **kwargs):
        asked.update(kwargs)
        return io.BytesIO(b"%PDF")

    monkeypatch.setattr("smbclient.open_file", open_file)
    assert await smb.read_bytes("a.pdf") == b"%PDF"
    assert asked["share_access"] == "r"  # readers yes, writers no


@pytest.mark.asyncio
@pytest.mark.parametrize("status, busy", [(0xC0000043, True), (0xC0000054, True), (0xC0000022, False)])
async def test_only_a_file_in_use_counts_as_busy(smb, monkeypatch, status, busy):
    def refuse(*_args, **_kwargs):
        raise SMBOSError(status, "a.pdf")

    def missing(*_args, **_kwargs):
        raise FileNotFoundError

    monkeypatch.setattr("smbclient.open_file", refuse)
    monkeypatch.setattr("smbclient.rename", refuse)
    monkeypatch.setattr("smbclient.stat", missing)
    for call in (smb.read_bytes("a.pdf"), smb.move_to_subdir("a.pdf", "processed")):
        with pytest.raises(OSError) as raised:
            await call
        assert isinstance(raised.value, FileBusy) is busy


class _Watcher:
    """Answers each wait() with the next step: a list of changes or an error."""

    steps: list = []

    def __init__(self, _open):
        self.result = None

    def start(self, _flags):
        pass

    def wait(self):
        step = self.steps.pop(0) if self.steps else ConnectionError("end")
        if isinstance(step, Exception):
            raise step
        self.result = step


async def _watch(smb, monkeypatch, steps, listed):
    """Run the loop over ``steps``; what the settle timer was told, per listing."""
    seen, lists = [], []

    async def list_files(pattern=None):
        lists.append(1)
        answer = listed[min(len(lists), len(listed)) - 1]
        if isinstance(answer, Exception):
            raise answer
        return [FileInfo(name, 1, 0.0) for name in answer]

    monkeypatch.setattr("smbprotocol.change_notify.FileSystemWatcher", _Watcher)
    _Watcher.steps = list(steps)
    monkeypatch.setattr(smb, "_open_inbox_dir", lambda: None)
    monkeypatch.setattr(smb, "list_files", list_files)
    smb._debouncer = SettleDebouncer(60, lambda _name: None)
    monkeypatch.setattr(smb._debouncer, "on_change", seen.append)
    return seen, lists


def _change(name):
    return SimpleNamespace(file_name=name, action=FileAction.FILE_ACTION_ADDED)


@pytest.mark.asyncio
async def test_looks_once_when_the_watch_begins_and_after_an_overflow(smb, monkeypatch):
    steps = [[_change("b.pdf")], [], [_change("d.pdf")]]
    seen, lists = await _watch(smb, monkeypatch, steps, [["a.pdf", ".hidden"], ["c.pdf"]])
    with pytest.raises(ConnectionError):
        await smb._notify_loop_once()
    assert seen == ["a.pdf", "b.pdf", "c.pdf", "d.pdf"]
    assert len(lists) == 2  # no listing for ordinary events


@pytest.mark.asyncio
async def test_looks_again_after_a_lost_connection(smb, monkeypatch):
    steps = [[_change("a.pdf")], ConnectionError("gone"), [_change("c.pdf")]]
    seen, _ = await _watch(smb, monkeypatch, steps, [[], ["b.pdf"], []])
    task = asyncio.create_task(smb._watch_with_reconnect())
    async with asyncio.timeout(2):
        while "c.pdf" not in seen:
            await asyncio.sleep(0.002)
    task.cancel()
    assert seen == ["a.pdf", "b.pdf", "c.pdf"]


@pytest.mark.asyncio
async def test_backoff_grows_until_the_watch_really_works(smb, monkeypatch):
    asked = []

    def delay(attempt, _base, _cap):
        asked.append(attempt)
        return 0

    monkeypatch.setattr("renfield_mcp_filesystem.providers.smb.reconnect_delay", delay)
    down = OSError("unreachable")
    await _watch(smb, monkeypatch, [[_change("a.pdf")]], [down, down, []])
    task = asyncio.create_task(smb._watch_with_reconnect())
    async with asyncio.timeout(2):
        while len(asked) < 3:
            await asyncio.sleep(0.002)
    task.cancel()
    assert asked[:3] == [0, 1, 0]


@pytest.mark.asyncio
async def test_a_watch_that_is_accepted_and_then_refused_backs_off_and_tells_once(smb, monkeypatch):
    asked, told = [], []

    async def on_disconnect(*args):
        told.append(args)

    monkeypatch.setattr(
        "renfield_mcp_filesystem.providers.smb.reconnect_delay",
        lambda attempt, *_: asked.append(attempt) or 0,
    )
    await _watch(smb, monkeypatch, [], [[]])  # every wait() raises at once
    smb.set_disconnect_hook(on_disconnect)
    task = asyncio.create_task(smb._watch_with_reconnect())
    async with asyncio.timeout(2):
        while len(asked) < 5:
            await asyncio.sleep(0.002)
    task.cancel()
    assert asked[:5] == [0, 1, 2, 3, 4]
    assert len(told) == 1


@pytest.mark.asyncio
async def test_each_new_try_closes_the_connection_of_the_last(smb, monkeypatch):
    opened, closed = [], []

    def open_dir():
        n = len(opened)
        opened.append(n)
        connection = SimpleNamespace(disconnect=lambda _close: closed.append(n))
        return SimpleNamespace(connection=connection)

    monkeypatch.setattr("renfield_mcp_filesystem.providers.smb.reconnect_delay", lambda *_: 0)
    await _watch(smb, monkeypatch, [], [OSError("listing refused")])
    monkeypatch.setattr(smb, "_open_inbox_dir", open_dir)
    task = asyncio.create_task(smb._watch_with_reconnect())
    async with asyncio.timeout(2):
        while len(opened) < 5:
            await asyncio.sleep(0.002)
    task.cancel()
    assert closed[:4] == [0, 1, 2, 3]


def test_a_failed_open_leaves_no_connection(smb, monkeypatch):
    closed = []

    class Connection:
        def __init__(self, *_args):
            pass

        def connect(self):
            raise OSError("refused")

        def disconnect(self, close):
            closed.append(close)

    monkeypatch.setattr("smbprotocol.connection.Connection", Connection)
    with pytest.raises(OSError, match="refused"):
        smb._open_inbox_dir()
    assert closed == [False]


@pytest.mark.asyncio
async def test_a_part_locked_while_reading_is_busy(smb, monkeypatch):
    header = SMB2HeaderResponse()
    header["status"] = 0xC0000054

    class Locked(io.BytesIO):
        def read(self, *_args):
            raise SMBResponseException(header)

    monkeypatch.setattr("smbclient.open_file", lambda *_a, **_k: Locked())
    with pytest.raises(FileBusy):
        await smb.read_bytes("a.pdf")


@pytest.mark.asyncio
@pytest.mark.parametrize("status, gone", [(0xC0000034, True), (0xC000000F, True), (0xC00000B5, False)])
async def test_only_a_missing_file_is_gone(smb, monkeypatch, status, gone):
    def refuse(*_args, **_kwargs):
        raise SMBOSError(status, "a.pdf")

    monkeypatch.setattr("smbclient.stat", refuse)
    if gone:
        assert await smb.stat("a.pdf") is None
    else:
        with pytest.raises(OSError):
            await smb.stat("a.pdf")
