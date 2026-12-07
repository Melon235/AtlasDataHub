"""POSIX shared-directory publication and bounded local operator CLI invocation."""

import errno
import fcntl
import hashlib
import json
import math
import os
import re
import stat
import subprocess
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from services.control_plane.schemas.contracts import McpTraceCorrelation, Principal
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.knowledge_sync_service import (
    MAX_BYTES,
    AtlasRagSyncReceipt,
    KnowledgeDocumentIngestRequest,
    KnowledgeFileOperations,
    KnowledgeFileWriteReceipt,
    KnowledgeStagedFile,
    KnowledgeSyncError,
    check_relative_path,
)

_DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_ID = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,255}")


def _io_error(exc: OSError) -> KnowledgeSyncError:
    return KnowledgeSyncError(
        "INVALID_KNOWLEDGE_PATH"
        if exc.errno in {errno.ENOTDIR, errno.ELOOP, errno.ENAMETOOLONG}
        else "KNOWLEDGE_WRITE_FAILED"
    )


@contextmanager
def _root_fd(root: Path, *, create: bool = False) -> Iterator[int]:
    # Walk even the configured root without following symlinks in its ancestry.
    absolute = root.absolute()
    with ExitStack() as stack:
        try:
            if ".." in absolute.parts:
                raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
            fd = os.open(absolute.anchor, _DIR)
            stack.callback(os.close, fd)
            for name in absolute.parts[1:]:
                if create:
                    try:
                        os.mkdir(name, 0o750, dir_fd=fd)
                    except FileExistsError:
                        pass
                fd = os.open(name, _DIR, dir_fd=fd)
                stack.callback(os.close, fd)
        except OSError as exc:
            raise _io_error(exc) from None
        yield fd


class _LockedDirectory:
    def __init__(self, root: Path, fd: int, limit: int) -> None:
        self.root, self.fd, self.limit = root, fd, limit

    def validate_serving_scope(
        self,
        relative_path: str,
        request: KnowledgeDocumentIngestRequest,
        principal: Principal,
        byte_size: int,
    ) -> None:
        # The live MCP server observes file replacements independently of sync/commit.
        # Compare its authoritative routing metadata before publishing even the first byte.
        try:
            fd = os.open(
                ".atlasrag-mcp.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.fd
            )
        except FileNotFoundError:
            return  # A legacy sync-only directory has no Stage 13 serving manifest.
        except OSError:
            raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH") from None
        try:
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > MAX_BYTES:
                    raise ValueError
                raw = stream.read(MAX_BYTES + 1)
                if len(raw) > MAX_BYTES:
                    raise ValueError
                entries = json.loads(raw)["documents"]
            if not isinstance(entries, list):
                raise ValueError
            matches = [
                entry
                for entry in entries
                if entry["path"] == relative_path or entry.get("document_id") == request.document_id
            ]
            if len(matches) != 1 or any(
                matches[0].get(key) != value
                for key, value in (
                    ("path", relative_path),
                    ("document_id", request.document_id),
                    ("domain_id", request.domain_id),
                    ("classification", request.classification.value),
                    ("document_version", request.document_version),
                )
            ):
                raise AuthorizationDeniedError
            acl = matches[0].get("acl_principals")
            if (
                not isinstance(acl, list)
                or not all(isinstance(name, str) for name in acl)
                or not set(acl).intersection((principal.principal_id, *principal.roles))
            ):
                raise AuthorizationDeniedError
            if byte_size > 8 * 1024 * 1024:
                raise ScopeValidationError("INVALID_SCOPE")
        except (ValueError, TypeError, KeyError, AttributeError, RecursionError, OSError):
            raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH") from None

    @contextmanager
    def stage_write(self, relative_path: str, data: bytes) -> Iterator[KnowledgeStagedFile]:
        check_relative_path(relative_path, document=True)
        if not 1 <= len(data) <= self.limit:
            raise KnowledgeSyncError("KNOWLEDGE_WRITE_FAILED")
        parts = relative_path.split("/")
        leaf = parts[-1]
        temp = ".ingest_" + uuid4().hex
        # An unresolved COMMIT retains the predecessor (or an absence marker).
        backup = ".ingest_undo_" + hashlib.sha256(leaf.encode()).hexdigest()
        absent = backup + ".absent"
        staged = KnowledgeStagedFile(
            KnowledgeFileWriteReceipt(
                relative_path=relative_path,
                content_sha256=hashlib.sha256(data).hexdigest(),
                byte_size=len(data),
            )
        )
        parent = self.fd
        has_temp = has_backup = has_absent = installed = False
        created: list[tuple[int, str]] = []
        with ExitStack() as stack:
            try:
                try:
                    if (
                        not (self.root / relative_path)
                        .resolve()
                        .is_relative_to(self.root.resolve())
                    ):
                        raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
                    for part in parts[:-1]:
                        try:
                            child = os.open(part, _DIR, dir_fd=parent)
                        except FileNotFoundError:
                            os.mkdir(part, mode=0o750, dir_fd=parent)
                            created.append((parent, part))
                            child = os.open(part, _DIR, dir_fd=parent)
                        stack.callback(os.close, child)
                        parent = child
                    for marker in (backup, absent):
                        try:
                            os.stat(marker, dir_fd=parent, follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        raise KnowledgeSyncError("KNOWLEDGE_WRITE_FAILED")
                    try:
                        info = os.stat(leaf, dir_fd=parent, follow_symlinks=False)
                    except FileNotFoundError:
                        info = None
                    if info is not None:
                        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                            raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
                        # The old inode (including its mode and ACL) survives replacement.
                        os.link(
                            leaf,
                            backup,
                            src_dir_fd=parent,
                            dst_dir_fd=parent,
                            follow_symlinks=False,
                        )
                        has_backup = True
                    else:
                        marker_fd = os.open(
                            absent,
                            os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
                            0o600,
                            dir_fd=parent,
                        )
                        os.close(marker_fd)
                        has_absent = True
                    # Persist the recovery evidence before exposing the candidate,
                    # including a process exit before COMMIT acknowledgement.
                    os.fsync(parent)
                    fd = os.open(
                        temp,
                        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                        0o640 if info is None else (info.st_mode & 0o640),
                        dir_fd=parent,
                    )
                    has_temp = True
                    with os.fdopen(fd, "wb") as handle:
                        handle.write(data)
                        handle.flush()
                        os.fsync(handle.fileno())
                    os.replace(temp, leaf, src_dir_fd=parent, dst_dir_fd=parent)
                    has_temp = False
                    installed = True
                    os.fsync(parent)
                except RuntimeError:  # Path.resolve() detected a symlink loop (Python 3.11).
                    raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH") from None
                except OSError as exc:
                    raise _io_error(exc) from None
                yield staged
            finally:
                try:
                    if installed and not staged.accepted and not staged.commit_unknown:
                        if has_backup:
                            os.replace(backup, leaf, src_dir_fd=parent, dst_dir_fd=parent)
                            has_backup = False
                        else:
                            os.unlink(leaf, dir_fd=parent)
                        os.fsync(parent)
                    if has_temp:
                        os.unlink(temp, dir_fd=parent)
                    if has_backup and not staged.commit_unknown:
                        os.unlink(backup, dir_fd=parent)
                    if has_absent and not staged.commit_unknown:
                        os.unlink(absent, dir_fd=parent)
                    os.fsync(parent)
                    if not staged.accepted and not staged.commit_unknown:
                        for parent_fd, part in reversed(created):
                            os.rmdir(part, dir_fd=parent_fd)
                except OSError:
                    raise KnowledgeSyncError("KNOWLEDGE_WRITE_FAILED") from None


class LocalSharedKnowledgeWriter:
    def __init__(self, shared_root: Path, max_file_bytes: int = MAX_BYTES) -> None:
        if not 1 <= max_file_bytes <= MAX_BYTES:
            raise ValueError("invalid knowledge file size limit")
        self._root, self._limit = shared_root, max_file_bytes

    @contextmanager
    def serialized(self) -> Iterator[KnowledgeFileOperations]:
        # The CLI scans a directory. Hold a root-wide lease through DB outcome and
        # possible compensation; fresh open file descriptions also serialize threads.
        with _root_fd(self._root) as fd:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
            except OSError:
                raise KnowledgeSyncError("KNOWLEDGE_WRITE_FAILED") from None
            yield _LockedDirectory(self._root, fd, self._limit)


def _verify_sync_tree(directory: int, current_document: str) -> None:
    # Sync scans the entire domain, including siblings of the ingested file.
    def fail(exc: OSError) -> None:
        raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH") from None

    target = Path(current_document)
    own_backup = target.with_name(
        ".ingest_undo_" + hashlib.sha256(target.name.encode()).hexdigest()
    )
    for folder, dirs, files, fd in os.fwalk(
        ".", dir_fd=directory, follow_symlinks=False, onerror=fail
    ):
        for name in dirs + files:
            if name.startswith(".ingest_undo_") and Path(folder, name) not in (
                own_backup,
                own_backup.with_suffix(".absent"),
            ):
                # Another document in this scan still has an unresolved control-plane commit.
                raise KnowledgeSyncError("KNOWLEDGE_WRITE_FAILED")
            st = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if not (stat.S_ISDIR(st.st_mode) or (stat.S_ISREG(st.st_mode) and st.st_nlink == 1)):
                raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")


def stage13_document_id(relative_path: str) -> str:
    """Stage 13 identifies a document by its canonical path relative to the served root."""
    path = check_relative_path(relative_path, document=True)
    identity = json.dumps({"relative_source_path": path}, separators=(",", ":"), ensure_ascii=False)
    return "doc_" + hashlib.sha256(identity.encode("utf-8")).hexdigest()


@contextmanager
def _canonical_sync_view(
    domain_fd: int,
    local_name: str,
    relative_path: str,
    expected_hash: str,
    scratch_dir: Path | None = None,
) -> Iterator[int]:
    """Give the CLI its root-relative identity without granting access to sibling domains."""
    with ExitStack() as stack:
        parent = domain_fd
        parts = local_name.split("/")
        try:
            for part in parts[:-1]:
                parent = os.open(part, _DIR, dir_fd=parent)
                stack.callback(os.close, parent)
            fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
            with os.fdopen(fd, "rb") as source:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size > MAX_BYTES:
                    raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
                data = source.read(MAX_BYTES + 1)
            if len(data) > MAX_BYTES or hashlib.sha256(data).hexdigest() != expected_hash:
                raise KnowledgeSyncError("SYNC_REVISION_MISMATCH")
            tmp = Path(stack.enter_context(TemporaryDirectory(dir=scratch_dir)))
            target = tmp / relative_path
            target.parent.mkdir(parents=True)
            target.write_bytes(data)
            directory = stack.enter_context(_root_fd(tmp))
        except OSError as exc:
            raise _io_error(exc) from None
        yield directory


class SubprocessAtlasRagSyncRunner:
    def __init__(
        self,
        shared_root: Path,
        executable: str = "atlasrag",
        timeout_seconds: float = 30.0,
        runner: Callable[..., subprocess.CompletedProcess[bytes]] = subprocess.run,
        *,
        scratch_dir: Path | None = None,
    ) -> None:
        name_pattern = r"[A-Za-z0-9_][A-Za-z0-9_.-]*"
        if not re.fullmatch(rf"/?(?:[A-Za-z0-9_.-]+/)*{name_pattern}", executable) or any(
            part in {".", ".."} for part in executable.split("/")
        ):
            raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED")
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED")
        self._scratch_dir = scratch_dir
        self._root, self._executable, self._timeout, self._run = (
            shared_root,
            executable,
            timeout_seconds,
            runner,
        )

    def run_sync(
        self,
        *,
        domain_id: str,
        knowledge_dir_relpath: str,
        relative_path: str,
        document_id: str,
        content_sha256: str,
        trace_id: str,
    ) -> AtlasRagSyncReceipt:
        check_relative_path(knowledge_dir_relpath)
        check_relative_path(relative_path, document=True)
        if not relative_path.startswith(knowledge_dir_relpath + "/"):
            raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
        try:
            McpTraceCorrelation.from_trace_id(trace_id)
        except ValueError:
            raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED") from None
        if (
            not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", domain_id)
            or trace_id.startswith("-")
            or not re.fullmatch(r"[0-9a-f]{64}", content_sha256)
        ):
            raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED")
        canonical = stage13_document_id(relative_path)
        if re.fullmatch(r"doc_[0-9a-f]{64}", document_id) and document_id != canonical:
            raise KnowledgeSyncError("SYNC_REVISION_MISMATCH")
        # Pin the domain directory for the lifetime of the CLI (even if its name
        # changes). Neither a host path nor the executable path enters the receipt.
        args = [
            "sync",
            "--knowledge-dir",
            knowledge_dir_relpath,
            "--domain",
            domain_id,
            "--trace-id",
            trace_id,
            "--json",
        ]
        with _root_fd(self._root / knowledge_dir_relpath) as directory, ExitStack() as scan:
            try:
                _verify_sync_tree(
                    directory, relative_path.removeprefix(knowledge_dir_relpath + "/")
                )
                if document_id == canonical:
                    directory = scan.enter_context(
                        _canonical_sync_view(
                            directory,
                            relative_path.removeprefix(knowledge_dir_relpath + "/"),
                            relative_path,
                            content_sha256,
                            self._scratch_dir,
                        )
                    )
                # A sealed Linux memfd enforces the cap in the kernel, while the CLI
                # is writing. One sentinel byte distinguishes a full valid response.
                cap = 65536
                output_fd = os.memfd_create("sync-receipt", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
                with os.fdopen(output_fd, "w+b", buffering=0) as output:
                    os.ftruncate(output.fileno(), cap + 1)
                    fcntl.fcntl(
                        output.fileno(),
                        # Linux UAPI values, also for Python builds using older libc headers.
                        getattr(fcntl, "F_ADD_SEALS", 1033),
                        getattr(fcntl, "F_SEAL_GROW", 4)
                        | getattr(fcntl, "F_SEAL_SHRINK", 2)
                        | getattr(fcntl, "F_SEAL_SEAL", 1),
                    )
                    proc = self._run(
                        [self._executable, *args[:2], f"/proc/self/fd/{directory}", *args[3:]],
                        pass_fds=(directory,),
                        shell=False,
                        env={"PATH": os.environ.get("PATH", os.defpath), "LANG": "C.UTF-8"},
                        stdin=subprocess.DEVNULL,
                        stdout=output,
                        stderr=subprocess.DEVNULL,
                        timeout=self._timeout,
                        check=False,
                    )
                    if proc.returncode:
                        raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED")
                    length = output.tell()
                    output.seek(0)
                    raw = (
                        proc.stdout
                        if proc.stdout is not None
                        else output.read(min(length, cap + 1))
                    )
                if not raw or len(raw) > cap:
                    raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED")
                reply = json.loads(raw)
                if (
                    not isinstance(reply, dict)
                    or any(
                        not isinstance(reply.get(k), str) or not _ID.fullmatch(reply[k])
                        for k in ("revision_id", "sync_id")
                    )
                    or not isinstance(reply.get("content_hash"), str)
                    or not re.fullmatch(r"[0-9a-f]{64}", reply["content_hash"])
                    or reply.get("document_id", document_id) != document_id
                ):
                    raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED")
                if reply["content_hash"] != content_sha256:
                    raise KnowledgeSyncError("SYNC_REVISION_MISMATCH")
            except subprocess.TimeoutExpired:
                raise KnowledgeSyncError("ATLASRAG_SYNC_TIMEOUT") from None
            except (OSError, ValueError, RecursionError, subprocess.SubprocessError):
                raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED") from None
        return AtlasRagSyncReceipt(
            sync_id=reply["sync_id"],
            status="SUCCEEDED",
            observed_revision_id=reply["revision_id"],
            observed_content_hash=reply["content_hash"],
            command_argv=("atlasrag", *args),
            completed_at=datetime.now(UTC),
        )


class InMemoryAtlasRagSyncRunner:
    def run_sync(
        self,
        *,
        domain_id: str,
        knowledge_dir_relpath: str,
        relative_path: str,
        document_id: str,
        content_sha256: str,
        trace_id: str,
    ) -> AtlasRagSyncReceipt:
        return AtlasRagSyncReceipt(
            sync_id=f"sync_{trace_id}",
            status="SUCCEEDED",
            observed_revision_id=f"rev_{content_sha256[:16]}",
            observed_content_hash=content_sha256,
            completed_at=datetime.now(UTC),
        )
