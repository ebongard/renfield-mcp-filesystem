"""SMB provider — event-driven via SMB2 ``CHANGE_NOTIFY`` (NEVER polling).

SMB has no CLOSE_WRITE equivalent: ``CHANGE_NOTIFY`` reports add/modify/rename
events, but not when a writer is *done*. So we debounce — a file is "settled"
once it has had no further change events for ``settle_seconds`` (an event-loop
timer per file; not a filesystem poll). The CHANGE_NOTIFY request itself blocks
server-side until a change occurs, so the watch loop is genuinely event-driven.

The settle debouncer + the change-action classification are unit-tested; the
live SMB connection, CHANGE_NOTIFY loop, and file I/O require a real share and
are exercised by the .159 E2E.
"""

from __future__ import annotations

import asyncio
import errno
import fnmatch
import logging
import ntpath
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import contextmanager, suppress

from ..config import SmbRoot
from .base import (
    FileBusy,
    FileInfo,
    FolderProvider,
    SettledFile,
    collision_candidates,
    is_bare_filename,
    safe_relpath,
)

logger = logging.getLogger("renfield-mcp-filesystem.smb")


def reconnect_delay(attempt: int, base: float = 2.0, cap: float = 60.0) -> float:
    """Exponential backoff for SMB reconnect attempts, capped."""
    return min(base * (2 ** attempt), cap)


#: STATUS_SHARING_VIOLATION, STATUS_FILE_LOCK_CONFLICT
_BUSY = {0xC0000043, 0xC0000054}
_NO_SUCH_FILE = 0xC000000F  # the library gives it no errno


@contextmanager
def busy_as_such() -> Iterator[None]:
    """Turn the server's "in use by another program" into ``FileBusy``."""
    try:
        yield
    except Exception as exc:
        # Opening and renaming raise an OSError with ``ntstatus``; reading lets the
        # library's own error through, with ``status``.
        status = getattr(exc, "ntstatus", None) or getattr(exc, "status", None)
        if status in _BUSY:
            raise FileBusy(f"the server answered {status:#x}") from exc
        raise


def classify_action(action: int) -> str:
    """Map an SMB ``FileAction`` to a settle-debouncer signal: a file appearing
    or being written is a ``"change"`` (arms/re-arms settle); a file going away
    is a ``"remove"`` (cancels a pending settle); anything else is ``"ignore"``."""
    from smbprotocol.change_notify import FileAction

    if action in (
        FileAction.FILE_ACTION_ADDED,
        FileAction.FILE_ACTION_MODIFIED,
        FileAction.FILE_ACTION_RENAMED_NEW_NAME,
    ):
        return "change"
    if action in (
        FileAction.FILE_ACTION_REMOVED,
        FileAction.FILE_ACTION_REMOVED_BY_DELETE,
        FileAction.FILE_ACTION_RENAMED_OLD_NAME,
    ):
        return "remove"
    return "ignore"


class SettleDebouncer:
    """Per-file settle via event-loop timers. ``on_change`` (re)arms a timer;
    after ``settle_seconds`` of quiet for that name, ``emit(name)`` fires.
    ``on_remove`` cancels a pending timer. Timer-based — never polls."""

    def __init__(self, settle_seconds: float, emit: Callable[[str], None]):
        self._settle = settle_seconds
        self._emit = emit
        self._timers: dict[str, asyncio.TimerHandle] = {}

    def on_change(self, name: str) -> None:
        loop = asyncio.get_event_loop()
        existing = self._timers.get(name)
        if existing is not None:
            existing.cancel()
        self._timers[name] = loop.call_later(self._settle, self._fire, name)

    def on_remove(self, name: str) -> None:
        handle = self._timers.pop(name, None)
        if handle is not None:
            handle.cancel()

    def _fire(self, name: str) -> None:
        self._timers.pop(name, None)
        self._emit(name)

    def cancel_all(self) -> None:
        for handle in self._timers.values():
            handle.cancel()
        self._timers.clear()


class SmbProvider(FolderProvider):
    def __init__(self, root: SmbRoot, settle_seconds: float = 2.0):
        super().__init__(root.name)
        self._root = root
        self._inbox_unc = _unc(root.server, root.share, root.path)
        self._queue: asyncio.Queue[SettledFile] = asyncio.Queue()
        self._debouncer: SettleDebouncer | None = None
        self._settle_seconds = settle_seconds
        self._notify_task: asyncio.Task | None = None
        self._dir_open = None
        self._connected = False
        self._last_error: str | None = None
        self._reconnect_base = 2.0
        self._reconnect_cap = 60.0
        self._excluded = {root.processed_subdir, root.failed_subdir}
        self._creds = None
        #: Since when this watch runs, and whether it has reported anything.
        self._watching_since: float | None = None
        self._reported = False
        #: Events may have been lost; the inbox is read once as soon as we watch.
        #: True at first: the engine's startup listing may run before the watch.
        self._rescan_due = True

    @property
    def last_error(self) -> str | None:
        return self._last_error

    def _ck(self) -> dict:
        """Per-operation SMB connection kwargs (username/password/port).

        Passed to EVERY smbclient call so a file op self-authenticates. Without
        this, ops relied on the single startup `register_session`; an idle SMB
        disconnect drops that pooled session and smbclient then auto-registers a
        NEW session WITHOUT credentials → SMBAuthenticationError ("no username or
        password"), and files silently pile up in the inbox until a restart."""
        if self._creds is None:
            self._creds = self._root.credentials()
        return {
            "username": self._creds.username,
            "password": self._creds.password,
            "port": self._root.port,
        }

    # -- lifecycle --

    async def connect(self) -> None:
        import smbclient

        self._creds = self._root.credentials()
        await asyncio.to_thread(
            smbclient.register_session,
            self._root.server, username=self._creds.username, password=self._creds.password,
            port=self._root.port,
        )
        # ensure the watched inbox + the (share-root-level) processed/failed
        # dirs exist. processed/failed are SIBLINGS of the inbox at the share
        # root (see _root_unc), not nested under it — so a share laid out as
        # \\server\share\{incomming,processed,failed} works as-is.
        await asyncio.to_thread(smbclient.makedirs, self._inbox_unc, exist_ok=True, **self._ck())
        for sub in (self._root.processed_subdir, self._root.failed_subdir):
            await asyncio.to_thread(smbclient.makedirs, self._root_unc(sub), exist_ok=True, **self._ck())

    async def start(self) -> None:
        await self.connect()
        loop = asyncio.get_running_loop()

        def _emit(name: str) -> None:
            loop.call_soon_threadsafe(self._queue.put_nowait, SettledFile(name))

        self._debouncer = SettleDebouncer(self._settle_seconds, _emit)
        self._notify_task = asyncio.create_task(self._watch_with_reconnect())
        self._connected = True

    async def stop(self) -> None:
        self._connected = False
        if self._notify_task is not None:
            self._notify_task.cancel()
            self._notify_task = None
        if self._debouncer is not None:
            self._debouncer.cancel_all()
        await self._close_watch()

    async def _close_watch(self) -> None:
        """Drop the watch's own connection; the server closes what was open on it.
        Nothing is sent: the connection may be the very thing that is broken."""
        opened, self._dir_open = self._dir_open, None
        if opened is not None:
            try:
                await asyncio.to_thread(opened.connection.disconnect, False)
            except Exception as exc:  # noqa: BLE001
                logger.debug("root %s: closing the watch failed: %s", self.root_name, exc)

    async def watch(self) -> AsyncIterator[SettledFile]:
        while True:
            yield await self._queue.get()

    @property
    def connected(self) -> bool:
        return self._connected

    # -- CHANGE_NOTIFY loop (event-driven) with reconnect/backoff (T17) --

    async def _watch_with_reconnect(self) -> None:
        """Run the CHANGE_NOTIFY loop; on a disconnect/error, notify + reconnect
        with exponential backoff (the #1 real-world SMB/NFS failure)."""
        attempt = 0
        while True:
            self._watching_since, self._reported = None, False
            try:
                await self._notify_loop_once()  # runs until an error/disconnect
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self._connected = False
                self._last_error = str(exc)
                logger.error("root %s: SMB watch disconnected: %s", self.root_name, exc)
                await self._close_watch()
                if self._has_worked():
                    attempt = 0  # a new outage, not the old one
                if attempt == 0 and self._disconnect_hook is not None:
                    try:
                        await self._disconnect_hook(self.root_name, str(exc))
                    except Exception:  # noqa: BLE001
                        pass
                self._rescan_due = True  # what arrives until we watch again is unseen
                delay = reconnect_delay(attempt, self._reconnect_base, self._reconnect_cap)
                attempt += 1
                await asyncio.sleep(delay)
                continue
            attempt = 0  # a clean return (only on shutdown) resets backoff

    def _has_worked(self) -> bool:
        """Accepting the request proves nothing: some servers do and then fail it."""
        since = self._watching_since
        return self._reported or (
            since is not None and asyncio.get_running_loop().time() - since > self._reconnect_cap
        )

    async def _notify_loop_once(self) -> None:
        from smbprotocol.change_notify import CompletionFilter, FileSystemWatcher

        flags = (
            CompletionFilter.FILE_NOTIFY_CHANGE_FILE_NAME
            | CompletionFilter.FILE_NOTIFY_CHANGE_LAST_WRITE
            | CompletionFilter.FILE_NOTIFY_CHANGE_CREATION
        )
        self._dir_open = await asyncio.to_thread(self._open_inbox_dir)
        self._connected = True
        self._last_error = None
        while True:
            watcher = FileSystemWatcher(self._dir_open)
            watcher.start(flags)
            if self._rescan_due:
                # AFTER the watch began, so nothing can fall between the two.
                await self._rescan()
                self._rescan_due = False
            if self._watching_since is None:
                self._watching_since = asyncio.get_running_loop().time()
            # wait() blocks until the server reports a change — event-driven.
            # ``result`` is a PROPERTY (the list of changes), not a method.
            await asyncio.to_thread(watcher.wait)
            # None: the connection died while we waited; the next request will say so.
            self._reported = self._reported or watcher.result is not None
            changes = watcher.result or []
            for change in changes:
                self._handle_change(change)
            # Woken without a change: the server had more than its buffer holds
            # and dropped them all (STATUS_NOTIFY_ENUM_DIR). Look for ourselves.
            self._rescan_due = not changes

    async def _rescan(self) -> None:
        """One look at the inbox after events were lost. Not a poll: it answers a
        known gap. Each file goes through the settle timer like a changed one."""
        for info in await self.list_files():
            if self._debouncer is not None and not info.relpath.startswith("."):
                self._debouncer.on_change(info.relpath)

    def _handle_change(self, change) -> None:
        # change.file_name is relative to the watched dir (the inbox).
        name = getattr(change, "file_name", None) or change["file_name"].get_value()
        name = (name or "").replace("\\", "/").strip()
        # Only top-level inbox files. Drop: empty names (a dir-level notify with
        # no file name — would otherwise target the inbox itself), paths into a
        # subdir, the processed/failed subdirs, and dotfiles.
        if not name or "/" in name or name in self._excluded or name.startswith("."):
            return
        action = getattr(change, "action", None)
        if action is None:
            action = change["action"].get_value()
        kind = classify_action(int(action))
        if self._debouncer is None:
            return
        if kind == "change":
            self._debouncer.on_change(name)
        elif kind == "remove":
            self._debouncer.on_remove(name)

    def _open_inbox_dir(self):
        from smbprotocol.connection import Connection
        from smbprotocol.open import (
            CreateDisposition,
            CreateOptions,
            DirectoryAccessMask,
            FileAttributes,
            ImpersonationLevel,
            Open,
            ShareAccess,
        )
        from smbprotocol.session import Session
        from smbprotocol.tree import TreeConnect

        creds = self._root.credentials()
        conn = Connection(uuid.uuid4(), self._root.server, self._root.port)
        try:
            conn.connect()
            session = Session(conn, creds.username, creds.password)
            session.connect()
            tree = TreeConnect(session, rf"\\{self._root.server}\{self._root.share}")
            tree.connect()
            dir_rel = self._root.path.replace("/", "\\")
            dir_open = Open(tree, dir_rel)
            dir_open.create(
                ImpersonationLevel.Impersonation,
                DirectoryAccessMask.FILE_LIST_DIRECTORY | DirectoryAccessMask.SYNCHRONIZE,
                FileAttributes.FILE_ATTRIBUTE_DIRECTORY,
                ShareAccess.FILE_SHARE_READ | ShareAccess.FILE_SHARE_WRITE | ShareAccess.FILE_SHARE_DELETE,
                CreateDisposition.FILE_OPEN,
                CreateOptions.FILE_DIRECTORY_FILE,
            )
        except Exception:
            # Or every try to reconnect leaves one more connection behind.
            with suppress(Exception):
                conn.disconnect(False)
            raise
        return dir_open

    # -- on-demand file ops (smbclient; verified at E2E) --

    def _child_unc(self, relpath: str) -> str:
        """A path WITHIN the watched inbox (`<share>/<path>/<relpath>`).

        Defense in depth (review H5): validate the relpath here too, so a direct
        provider call (not routed through ``tools.split_path``) can't build a UNC
        containing ``..`` for the SMB server to resolve outside the inbox.
        """
        relpath = safe_relpath(relpath)
        return _unc(self._root.server, self._root.share, self._root.path, relpath)

    def _root_unc(self, relpath: str) -> str:
        """A path at the SHARE ROOT (`<share>/<relpath>`). The processed/failed
        subdirs live here — siblings of the inbox, not nested under it — so a
        `path: incomming` root moves files to `<share>/processed`, giving the
        `<share>/{incomming,processed,failed}` layout. With `path: ""`
        (watch the share root) this is identical to `_child_unc`.

        Guarded by ``safe_relpath`` (review H5 follow-up): the only caller builds
        ``<subdir>/<name>``, so a traversal smuggled through ``subdir`` (e.g. the
        backslash-separated ``..\\..\\evil`` that the tool-layer ``/``-only check
        missed) would otherwise reach the SMB server as ``..`` here. Normalizing
        ``\\``→``/`` and rejecting any ``..`` segment closes the move/write escape.
        """
        relpath = safe_relpath(relpath)
        return _unc(self._root.server, self._root.share, relpath)

    async def stat(self, relpath: str) -> FileInfo | None:
        import smbclient

        try:
            st = await asyncio.to_thread(smbclient.stat, self._child_unc(relpath), **self._ck())
        except OSError as exc:
            # Only "not there" is an answer. Any other refusal is an error, or the
            # file would count as gone and be forgotten.
            if exc.errno == errno.ENOENT or getattr(exc, "ntstatus", None) == _NO_SUCH_FILE:
                return None
            raise
        return FileInfo(relpath=relpath, size=st.st_size, mtime=st.st_mtime)

    async def read_bytes(self, relpath: str) -> bytes:
        import smbclient

        def _read() -> bytes:
            # Shared with other READERS (a preview, a virus scanner, the Finder):
            # the default is an exclusive open, which any of them makes fail. Not
            # shared with writers, so a half-written file still refuses.
            with busy_as_such(), smbclient.open_file(
                self._child_unc(relpath), mode="rb", share_access="r", **self._ck()
            ) as fh:
                return fh.read()

        return await asyncio.to_thread(_read)

    async def move_to_subdir(self, relpath: str, subdir: str) -> str:
        import smbclient

        # Defense in depth: an empty relpath resolves to the inbox dir itself,
        # so a move would relocate the whole inbox. The engine guards this, but
        # refuse here too — this must be impossible.
        if not relpath.strip().strip("/\\"):
            raise ValueError("refusing to move an empty relpath (would move the inbox)")
        name = ntpath.basename(relpath.replace("/", "\\"))

        def _move() -> str:
            dest_name = name
            i = 1
            while True:
                dest_rel = f"{subdir}/{dest_name}"
                try:
                    smbclient.stat(self._root_unc(dest_rel), **self._ck())
                except OSError:
                    break  # free slot
                stem, dot, ext = name.partition(".")
                dest_name = f"{stem}_{i}{dot}{ext}" if dot else f"{name}_{i}"
                i += 1
            # src is in the inbox; dest is the share-root processed/failed dir.
            with busy_as_such():
                smbclient.rename(self._child_unc(relpath), self._root_unc(dest_rel), **self._ck())
            return dest_rel

        return await asyncio.to_thread(_move)

    async def rename_within_processed(self, src_name: str, target_name: str) -> str | None:
        import smbclient

        if not is_bare_filename(src_name) or not is_bare_filename(target_name):
            raise ValueError("rename names must be bare filenames")
        procdir = self._root.processed_subdir

        def _do() -> str | None:
            src_rel = f"{procdir}/{src_name}"
            try:
                smbclient.stat(self._root_unc(src_rel), **self._ck())
            except OSError:
                return None  # idempotent no-op: already renamed / never moved here
            for cand in collision_candidates(target_name):
                if cand == src_name:
                    return src_rel  # already the target name
                dest_rel = f"{procdir}/{cand}"
                try:
                    smbclient.stat(self._root_unc(dest_rel), **self._ck())
                    continue  # taken by a different file → next candidate
                except OSError:
                    smbclient.rename(
                        self._root_unc(src_rel), self._root_unc(dest_rel), **self._ck()
                    )
                    return dest_rel
            return None  # unreachable (collision_candidates is infinite)

        return await asyncio.to_thread(_do)

    async def list_files(self, pattern: str | None = None) -> list[FileInfo]:
        import smbclient

        def _scan() -> list[FileInfo]:
            out: list[FileInfo] = []
            for entry in smbclient.scandir(self._inbox_unc, **self._ck()):
                if not entry.is_file():
                    continue  # excludes the processed/failed subdirs
                if pattern and not fnmatch.fnmatch(entry.name, pattern):
                    continue
                st = entry.stat()
                out.append(FileInfo(relpath=entry.name, size=st.st_size, mtime=st.st_mtime))
            return sorted(out, key=lambda fi: fi.relpath)

        return await asyncio.to_thread(_scan)


def _unc(server: str, share: str, *parts: str) -> str:
    """Build a ``\\\\server\\share\\...`` UNC path, skipping empty parts and
    normalising any forward slashes within a part to backslashes."""
    segments = [
        p.strip("/\\").replace("/", "\\") for p in parts if p and p.strip("/\\")
    ]
    tail = "\\".join(segments)
    base = rf"\\{server}\{share}"
    return f"{base}\\{tail}" if tail else base
