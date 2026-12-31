import asyncio
from collections.abc import AsyncIterator

import pytest

from renfield_mcp_filesystem.config import Config, LocalRoot
from renfield_mcp_filesystem.contract import MoveAction
from renfield_mcp_filesystem.engine import IngestEngine
from renfield_mcp_filesystem.providers.base import (
    FileBusy,
    FileInfo,
    FolderProvider,
    SettledFile,
)
from renfield_mcp_filesystem.pusher import PushOutcome


class FakeProvider(FolderProvider):
    def __init__(self, files, *, existing=(), events=()):
        super().__init__("r")
        self.files = dict(files)  # relpath -> bytes
        self._existing = list(existing)
        self._events = list(events)
        self.moved = []  # (relpath, subdir)
        self.started = False

    async def start(self):
        self.started = True

    async def stop(self):
        pass

    async def watch(self) -> AsyncIterator[SettledFile]:
        for r in self._events:
            yield SettledFile(r)

    async def stat(self, relpath):
        if relpath in self.files:
            return FileInfo(relpath, len(self.files[relpath]), 0.0)
        return None

    async def read_bytes(self, relpath):
        return self.files[relpath]

    async def move_to_subdir(self, relpath, subdir):
        self.moved.append((relpath, subdir))
        self.files.pop(relpath, None)
        return f"{subdir}/{relpath}"

    async def list_files(self, pattern=None):
        return [FileInfo(r, len(self.files[r]), 0.0) for r in self._existing if r in self.files]

    async def rename_within_processed(self, src_name, target_name):
        return None

    @property
    def connected(self):
        return True


class FakePusher:
    def __init__(self, outcome):
        self._outcome = outcome
        self.calls = []

    async def push(self, **kwargs):
        self.calls.append(kwargs)
        return self._outcome(kwargs) if callable(self._outcome) else self._outcome


def _cfg(max_mb=50):
    return Config(
        renfield_url="http://x", ingest_token="t",
        allowed_extensions=("pdf", "txt"), max_file_size_mb=max_mb,
    )


def _engine(provider, pusher, *, on_failed=None, on_fatal=None, max_retries=3,
            retry_base=0.001, backend_retry_max=None, empty_retry_max=None, stranded_retry=3600.0):
    # In tests the differentiated budgets default to max_retries (so a single
    # small cap keeps the async retry loops short) unless a test overrides them.
    return IngestEngine(
        config=_cfg(), root=LocalRoot(name="r", path="/watch"), provider=provider,
        pusher=pusher, on_failed=on_failed, on_fatal=on_fatal,
        max_retries=max_retries, retry_base_seconds=retry_base,
        backend_retry_max=max_retries if backend_retry_max is None else backend_retry_max,
        empty_retry_max=max_retries if empty_retry_max is None else empty_retry_max,
        retry_max_delay=0.001, stranded_retry=stranded_retry,
    )


@pytest.mark.asyncio
async def test_ingested_moves_to_processed():
    prov = FakeProvider({"a.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED, status="ingested", document_id=5))
    eng = _engine(prov, push)
    await eng._dispatch("a.pdf")
    assert prov.moved == [("a.pdf", "processed")]
    assert len(push.calls) == 1
    # pushed with the right sha + filename
    assert push.calls[0]["filename"] == "a.pdf" and len(push.calls[0]["sha256"]) == 64


@pytest.mark.asyncio
async def test_failed_status_moves_to_failed():
    prov = FakeProvider({"a.pdf": b"%PDF"})
    eng = _engine(prov, FakePusher(PushOutcome(move=MoveAction.FAILED, status="failed", detail="x")))
    await eng._dispatch("a.pdf")
    assert prov.moved == [("a.pdf", "failed")]


@pytest.mark.asyncio
async def test_oversize_moves_to_failed_without_push():
    # A >1 MB file against a 1 MB ceiling → failed, never pushed (security gate).
    prov = FakeProvider({"big.pdf": b"x" * (1024 * 1024 + 10)})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = IngestEngine(
        config=Config(renfield_url="http://x", ingest_token="t",
                      allowed_extensions=("pdf",), max_file_size_mb=1),
        root=LocalRoot(name="r", path="/w"), provider=prov, pusher=push,
    )
    await eng._dispatch("big.pdf")
    assert prov.moved == [("big.pdf", "failed")]
    assert push.calls == []  # never pushed


@pytest.mark.asyncio
async def test_empty_file_retries_then_fails():
    # 0 bytes at settle = likely a mid-copy read (SMB has no CLOSE_WRITE). The
    # engine retries a few times to let the copy finish; a file that stays empty
    # across the budget is genuinely empty → failed/ (never pushed).
    prov = FakeProvider({"e.pdf": b""})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push, empty_retry_max=3)
    await eng._dispatch("e.pdf")
    await asyncio.sleep(0.05)  # let the empty-wait retries run
    assert prov.moved == [("e.pdf", "failed")]
    assert push.calls == []  # never pushed an empty file


@pytest.mark.asyncio
async def test_empty_then_populated_is_pushed():
    # A file that is 0 bytes at first stat but has content by a later retry (the
    # copy finished) gets pushed, not failed.
    prov = FakeProvider({"e.pdf": b""})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED, status="ingested"))
    eng = _engine(prov, push, empty_retry_max=5)
    await eng._dispatch("e.pdf")
    prov.files["e.pdf"] = b"%PDF now has bytes"  # copy completes after first check
    await asyncio.sleep(0.05)
    assert prov.moved == [("e.pdf", "processed")]
    assert len(push.calls) == 1


@pytest.mark.asyncio
async def test_bad_extension_moves_to_failed_without_push():
    prov = FakeProvider({"m.exe": b"MZxx"})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push)
    await eng._dispatch("m.exe")
    assert prov.moved == [("m.exe", "failed")]
    assert push.calls == []


@pytest.mark.asyncio
async def test_create_only_dedup_same_path_processed_once():
    prov = FakeProvider({"a.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push)
    await eng._dispatch("a.pdf")
    await eng._dispatch("a.pdf")  # second event for same path — ignored (already moved)
    assert len(push.calls) == 1 and prov.moved == [("a.pdf", "processed")]


@pytest.mark.asyncio
async def test_retry_then_exhausts_and_notifies():
    prov = FakeProvider({"a.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.LEAVE))  # always retry
    failures = []

    async def on_failed(root, relpath, reason):
        failures.append((root, relpath, reason))

    eng = _engine(prov, push, on_failed=on_failed, max_retries=3, retry_base=0.001)
    await eng._dispatch("a.pdf")
    await asyncio.sleep(0.05)  # let the bounded backoff retries run
    assert len(push.calls) == 3  # attempt 0 + 2 retries (cap = backend_retry_max)
    assert prov.moved == []  # never moved — left in inbox
    assert failures and "retry_exhausted" in failures[0][2]


@pytest.mark.asyncio
async def test_transient_empty_during_backend_retry_does_not_fail():
    # REGRESSION: a file backend-retrying (doc still OCR'ing) that reads 0 bytes
    # on ONE stat (a momentary SMB/truncation glitch) must NOT be terminally
    # moved to failed/ as "empty". The empty budget counts CONSECUTIVE empty
    # reads; a reason change resets the count, so a lone 0-byte read can't inherit
    # the high backend-retry count and instantly trip the tiny empty cap.
    class FlakyStatProvider(FakeProvider):
        def __init__(self, files):
            super().__init__(files)
            self._n = 0

        async def stat(self, relpath):
            self._n += 1
            if self._n == 2:  # a single spurious 0-byte read on the 2nd check
                return FileInfo(relpath, 0, 0.0)
            return await super().stat(relpath)

    prov = FlakyStatProvider({"a.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.LEAVE))  # backend still OCR'ing
    failures = []

    async def on_failed(root, relpath, reason):
        failures.append((root, relpath, reason))

    eng = _engine(prov, push, on_failed=on_failed, max_retries=2,
                  backend_retry_max=5, empty_retry_max=2)
    await eng._dispatch("a.pdf")
    await asyncio.sleep(0.1)
    assert ("a.pdf", "failed") not in prov.moved  # never wrongly failed as empty
    assert not any("empty" in r[2] for r in failures)
    # It exhausts the BACKEND budget instead and is left in the inbox.
    assert failures and "retry_exhausted: retry" in failures[-1][2]


@pytest.mark.asyncio
async def test_backend_retry_uses_larger_budget_than_transient_cap():
    # A LEAVE = backend RETRY (doc still OCR'ing). It must use the LARGE backend
    # budget, not the small transient-error cap, so a minutes-long inbox backlog
    # can't strand the file. Here backend_retry_max=6 > max_retries=2.
    prov = FakeProvider({"a.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.LEAVE))  # always retry
    failures = []

    async def on_failed(root, relpath, reason):
        failures.append((root, relpath, reason))

    eng = _engine(prov, push, on_failed=on_failed, max_retries=2, backend_retry_max=6)
    await eng._dispatch("a.pdf")
    await asyncio.sleep(0.1)
    assert len(push.calls) == 6  # used backend_retry_max=6, not max_retries=2
    assert prov.moved == []  # left in inbox for the next reconcile
    assert failures and "retry_exhausted: retry" in failures[0][2]


@pytest.mark.asyncio
async def test_fatal_stops_root_and_notifies():
    prov = FakeProvider({"a.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.LEAVE, fatal=True, http_status=403))
    fatals = []

    async def on_fatal(root, reason):
        fatals.append((root, reason))

    eng = _engine(prov, push, on_fatal=on_fatal)
    await eng._dispatch("a.pdf")
    assert fatals == [("r", "http_403")]
    assert prov.moved == []  # fatal → file untouched


@pytest.mark.asyncio
async def test_startup_reconciliation_dispatches_existing():
    prov = FakeProvider({"old.pdf": b"%PDF"}, existing=["old.pdf"], events=[])
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push)
    await eng.run()  # start → reconcile existing → watch (no events) → return
    assert prov.started is True
    assert prov.moved == [("old.pdf", "processed")]


@pytest.mark.asyncio
async def test_run_processes_watch_events():
    prov = FakeProvider({"a.pdf": b"%PDF", "b.pdf": b"%PDF2"}, events=["a.pdf", "b.pdf"])
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push)
    await eng.run()
    assert sorted(prov.moved) == [("a.pdf", "processed"), ("b.pdf", "processed")]


@pytest.mark.asyncio
async def test_dotfiles_are_ignored():
    prov = FakeProvider({".DS_Store": b"junk", "real.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push)
    await eng._dispatch(".DS_Store")   # ignored — not processed/moved
    await eng._dispatch("real.pdf")
    assert prov.moved == [("real.pdf", "processed")]
    assert len(push.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["", "   ", "/", "\\", " / "])
async def test_empty_or_dir_level_event_never_moves_the_inbox(bad):
    # CRITICAL regression: an empty/whitespace/slash-only relpath resolves to the
    # inbox dir itself; dispatching it must NOT push or move anything (a move
    # would relocate the entire inbox into failed/).
    prov = FakeProvider({"real.pdf": b"%PDF"})
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push)
    await eng._dispatch(bad)
    assert prov.moved == []
    assert push.calls == []


@pytest.mark.asyncio
async def test_reconcile_redispatches_inbox_files():
    # Public reconcile() re-runs the one-shot inbox catch-up on demand (the
    # daemon calls it on backend recovery). A file left in the inbox is pushed.
    prov = FakeProvider({"left.pdf": b"%PDF"}, existing=["left.pdf"])
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED, status="ingested"))
    eng = _engine(prov, push)
    await prov.start()
    await eng.reconcile()
    assert prov.moved == [("left.pdf", "processed")]


@pytest.mark.asyncio
async def test_reconcile_noop_when_stopped():
    # A fatally-stopped root (token error) must NOT be re-reconciled — that needs
    # operator action, not an auto retry.
    prov = FakeProvider({"left.pdf": b"%PDF"}, existing=["left.pdf"])
    push = FakePusher(PushOutcome(move=MoveAction.PROCESSED))
    eng = _engine(prov, push)
    await eng.stop()  # sets _stopped
    await eng.reconcile()
    assert prov.moved == []
    assert push.calls == []


@pytest.mark.asyncio
async def test_push_semaphore_bounds_concurrency():
    # With a shared semaphore of 1, two concurrent dispatches must not push at
    # the same time (the flood-prevention property).
    import asyncio

    sem = asyncio.Semaphore(1)
    concurrent = 0
    peak = 0

    class SlowPusher:
        calls = []

        async def push(self, **kwargs):
            nonlocal concurrent, peak
            concurrent += 1
            peak = max(peak, concurrent)
            await asyncio.sleep(0.02)
            concurrent -= 1
            SlowPusher.calls.append(kwargs)
            return PushOutcome(move=MoveAction.PROCESSED)

    prov = FakeProvider({"a.pdf": b"%PDF", "b.pdf": b"%PDF"})
    eng = IngestEngine(
        config=_cfg(), root=LocalRoot(name="r", path="/watch"), provider=prov,
        pusher=SlowPusher(), push_semaphore=sem,
    )
    await asyncio.gather(eng._dispatch("a.pdf"), eng._dispatch("b.pdf"))
    assert peak == 1  # semaphore of 1 serialized the two pushes
    assert len(SlowPusher.calls) == 2


# -- files another program holds, and files given up on --


class BusyProvider(FakeProvider):
    """Refuses the first ``reads`` reads and ``moves`` moves as in use."""

    def __init__(self, files, *, reads=0, moves=0, **kw):
        super().__init__(files, **kw)
        self.reads, self.moves = reads, moves

    async def read_bytes(self, relpath):
        if self.reads > 0:
            self.reads -= 1
            raise FileBusy("in use")
        return await super().read_bytes(relpath)

    async def move_to_subdir(self, relpath, subdir):
        if self.moves > 0:
            self.moves -= 1
            raise FileBusy("in use")
        return await super().move_to_subdir(relpath, subdir)


_INGESTED = PushOutcome(move=MoveAction.PROCESSED, status="ingested", document_id=5)


async def _until(condition, timeout=2.0):
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.002)


@pytest.mark.asyncio
async def test_busy_file_outlasts_the_small_error_budget():
    prov, push, told = BusyProvider({"a.pdf": b"%PDF"}, reads=10), FakePusher(_INGESTED), []

    async def on_failed(*args):
        told.append(args)

    eng = _engine(prov, push, on_failed=on_failed, max_retries=3, backend_retry_max=50)
    await eng._dispatch("a.pdf")
    await _until(lambda: prov.moved)
    assert prov.moved == [("a.pdf", "processed")]
    assert len(push.calls) == 1 and told == []


@pytest.mark.asyncio
async def test_unmovable_file_is_not_pushed_again():
    prov, push = BusyProvider({"a.pdf": b"%PDF"}, moves=4), FakePusher(_INGESTED)
    eng = _engine(prov, push, backend_retry_max=50)
    await eng._dispatch("a.pdf")
    await _until(lambda: prov.moved)
    assert len(push.calls) == 1
    assert not eng._inflight and not eng._unmoved and not eng._retry_state


@pytest.mark.asyncio
async def test_unmovable_file_with_new_content_is_pushed_again():
    prov, push = BusyProvider({"a.pdf": b"%PDF"}, moves=1), FakePusher(_INGESTED)
    eng = _engine(prov, push, backend_retry_max=50, retry_base=0.02)
    eng._retry_max_delay = 0.02
    await eng._dispatch("a.pdf")
    prov.files["a.pdf"] = b"%PDF changed"
    await _until(lambda: prov.moved)
    assert [c["file_bytes"] for c in push.calls] == [b"%PDF", b"%PDF changed"]


@pytest.mark.asyncio
async def test_given_up_file_is_tried_again_and_reported_once():
    prov, push, told = BusyProvider({"a.pdf": b"%PDF"}, reads=8), FakePusher(_INGESTED), []

    async def on_failed(*args):
        told.append(args)

    eng = _engine(prov, push, on_failed=on_failed, backend_retry_max=3, stranded_retry=0.005)
    await eng._dispatch("a.pdf")
    await _until(lambda: prov.moved)
    assert told == [("r", "a.pdf", "retry_exhausted: busy")]
    assert not eng._stranded


@pytest.mark.asyncio
async def test_stop_ends_the_long_wait():
    prov = BusyProvider({"a.pdf": b"%PDF"}, reads=99)
    eng = _engine(prov, FakePusher(_INGESTED), backend_retry_max=1)
    await eng._dispatch("a.pdf")
    assert len(eng._retry_tasks) == 1
    await eng.stop()
    await _until(lambda: not eng._retry_tasks)
    assert prov.moved == []


@pytest.mark.asyncio
async def test_share_unreachable_at_boot_is_tried_again():
    prov, told, left = FakeProvider({"a.pdf": b"%PDF"}, existing=["a.pdf"]), [], [1, 1]

    async def start():
        if left:
            left.pop()
            raise OSError("no route to host")

    async def on_failed(*args):
        told.append(args)

    prov.start = start
    await _engine(prov, FakePusher(_INGESTED), on_failed=on_failed).run()
    assert prov.moved == [("a.pdf", "processed")]
    assert told == [("r", "", "start_failed: no route to host")]


@pytest.mark.asyncio
@pytest.mark.parametrize("moves", [0, 1])
async def test_content_saved_during_the_push_is_pushed_too(moves):
    """Whether or not the move works at once: v2 must not go to processed/ unseen."""
    prov = BusyProvider({"a.pdf": b"v1"}, moves=moves)

    def save_over(_kwargs):
        prov.files["a.pdf"] = b"version 2"
        return _INGESTED

    push = FakePusher(save_over)
    await _engine(prov, push, backend_retry_max=50)._dispatch("a.pdf")
    await _until(lambda: prov.moved)
    assert [c["file_bytes"] for c in push.calls] == [b"v1", b"version 2"]


@pytest.mark.asyncio
async def test_a_file_given_up_on_waits_once_however_often_it_is_seen():
    prov = BusyProvider({"a.pdf": b"x"}, reads=10**9)
    eng = _engine(prov, FakePusher(_INGESTED), backend_retry_max=1)
    for _ in range(10):
        await eng._dispatch("a.pdf")
    await _until(lambda: len(eng._retry_tasks) == 1)
    prov.reads = 0
    await eng._dispatch("a.pdf")  # done meanwhile: nothing left to wait for
    await _until(lambda: not eng._retry_tasks)
    assert prov.moved == [("a.pdf", "processed")]


@pytest.mark.asyncio
async def test_a_move_refused_for_good_is_reported_and_not_pushed_again():
    prov, push, told = FakeProvider({"a.pdf": b"x"}), FakePusher(_INGESTED), []

    async def refuse(_relpath, _subdir):
        raise PermissionError("denied")

    async def on_failed(*args):
        told.append(args)

    prov.move_to_subdir = refuse
    eng = _engine(prov, push, on_failed=on_failed, stranded_retry=0.005)
    await eng._dispatch("a.pdf")
    await _until(lambda: told)
    await asyncio.sleep(0.05)  # several long waits
    await eng.stop()
    assert len(push.calls) == 1
    assert told == [("r", "a.pdf", "retry_exhausted: processing_error")]


@pytest.mark.asyncio
async def test_a_file_that_cannot_be_looked_at_is_not_gone():
    prov, look = FakeProvider({"a.pdf": b"x"}), []
    stat = prov.stat

    async def fails_twice(relpath):
        look.append(1)
        if len(look) <= 2:
            raise OSError("server busy")
        return await stat(relpath)

    prov.stat = fails_twice
    await _engine(prov, FakePusher(_INGESTED), max_retries=5)._dispatch("a.pdf")
    await _until(lambda: prov.moved)
