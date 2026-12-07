"""Own the private directory and worker process tree for one Linux workbench."""

import ctypes
import json
import os
import select
import signal
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory


def _stop_workers(workers: list[subprocess.Popen[bytes]]) -> None:
    for worker in workers:
        if worker.poll() is None:
            try:
                os.killpg(worker.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

    deadline = time.monotonic() + 4
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid:
            continue
        if time.monotonic() >= deadline:
            # Orphaned grandchildren are adopted here, even if they called setsid().
            # No other thread reaps or can recycle these child PIDs.
            for child in Path("/proc/thread-self/children").read_text().split():
                try:
                    os.kill(int(child), signal.SIGKILL)
                except ProcessLookupError:
                    pass
        time.sleep(0.04)


def _sync_child(parent: int, directory: int, timeout: float, argv: list[str]) -> int:
    if select.select([parent], [], [], 0)[0]:
        return 1
    worker = subprocess.Popen(argv, pass_fds=(directory,), start_new_session=True)
    try:
        pidfd = os.pidfd_open(worker.pid)
        try:
            ready, _, _ = select.select([parent, pidfd], [], [], timeout)
            if not ready:
                return 124
            return 0 if pidfd in ready and worker.wait() == 0 else 1
        finally:
            os.close(pidfd)
    finally:
        _stop_workers([worker])


def main() -> None:
    pr_set_child_subreaper = 36
    if ctypes.CDLL(None).prctl(pr_set_child_subreaper, 1, 0, 0, 0) != 0:
        raise RuntimeError("无法启用子进程回收")
    if sys.argv[1:2] == ["sync"]:
        raise SystemExit(
            _sync_child(int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]), sys.argv[5:])
        )
    workers: list[subprocess.Popen[bytes]] = []
    with TemporaryDirectory(prefix="atlas-workbench-") as base:
        try:
            print(base, flush=True)
            # fd 0 is a private pipe. Only the launcher retains a writer. EOF is
            # guaranteed by the kernel on both orderly shutdown and owner death.
            while not any(worker.poll() is not None for worker in workers):
                ready, _, _ = select.select([sys.stdin], [], [], 0.2)
                if not ready:
                    continue
                command = sys.stdin.buffer.readline()
                if not command:
                    break
                args, env = json.loads(command)
                workers.append(
                    subprocess.Popen(
                        args,
                        env=env,
                        cwd=base,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        start_new_session=True,
                    )
                )
                print("READY", flush=True)
        finally:
            _stop_workers(workers)


if __name__ == "__main__":
    main()
