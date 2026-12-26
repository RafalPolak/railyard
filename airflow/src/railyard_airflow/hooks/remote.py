"""FTP and SFTP servers behind one small interface."""

from __future__ import annotations

import stat
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from ftplib import FTP, error_perm
from pathlib import PurePosixPath
from typing import IO, Any, Protocol

from railyard_airflow.logic.completeness import RemoteFile

CHUNK = 64 * 1024


class RemoteServer(Protocol):
    """What receiving needs from a file server. Paths are relative to the login directory."""

    def list(self, directory: str) -> list[RemoteFile]: ...

    def read(self, path: str, sink: Callable[[bytes], Any]) -> None: ...

    def move(self, path: str, directory: str) -> None: ...

    def delete(self, path: str) -> None: ...

    def write(self, path: str, file: IO[bytes]) -> None: ...


class Endpoint(Protocol):
    """A server that we know: its name is the id of its connection."""

    @property
    def name(self) -> str: ...

    @property
    def protocol(self) -> str: ...


class FtpServer:
    def __init__(self, ftp: FTP) -> None:
        self.ftp = ftp
        # SIZE is only defined for binary mode
        ftp.voidcmd("TYPE I")

    def list(self, directory: str) -> list[RemoteFile]:
        """NLST, then SIZE and MDTM per file. LIST has no fixed format and vsftpd has no MLSD."""
        found = []
        try:
            names = self.ftp.nlst(directory)
        except error_perm:  # Some servers say so if there is nothing, or no such directory
            return []
        for name in names:
            path = f"{directory}/{PurePosixPath(name).name}"
            try:
                size = self.ftp.size(path)
                stamp = self.ftp.voidcmd(f"MDTM {path}").split()[1]
            except error_perm:
                continue  # a directory, or a file that has just been moved away
            modified = datetime.strptime(stamp[:14], "%Y%m%d%H%M%S").replace(tzinfo=UTC)
            found.append(RemoteFile(path, size or 0, modified.isoformat()))
        return found

    def read(self, path: str, sink: Callable[[bytes], Any]) -> None:
        self.ftp.retrbinary(f"RETR {path}", sink, CHUNK)

    def _ensure(self, directory: str) -> None:
        parts = directory.split("/")
        for depth in range(1, len(parts) + 1):
            with suppress(error_perm):  # it is there already; if not, the next command says so
                self.ftp.mkd("/".join(parts[:depth]))

    def move(self, path: str, directory: str) -> None:
        self._ensure(directory)
        self.ftp.rename(path, f"{directory}/{PurePosixPath(path).name}")

    def delete(self, path: str) -> None:
        self.ftp.delete(path)

    def write(self, path: str, file: IO[bytes]) -> None:
        """Under another name until it is complete, so that nobody reads half a file."""
        self._ensure(str(PurePosixPath(path).parent))
        self.ftp.storbinary(f"STOR {path}.part", file, CHUNK)
        self.ftp.rename(f"{path}.part", path)


class SftpServer:
    def __init__(self, sftp: Any) -> None:
        self.sftp = sftp

    def list(self, directory: str) -> list[RemoteFile]:
        try:
            entries = self.sftp.listdir_attr(directory)
        except FileNotFoundError:
            return []
        return [
            RemoteFile(
                f"{directory}/{entry.filename}",
                entry.st_size,
                datetime.fromtimestamp(entry.st_mtime, UTC).isoformat(),
            )
            for entry in entries
            if stat.S_ISREG(entry.st_mode)
        ]

    def read(self, path: str, sink: Callable[[bytes], Any]) -> None:
        with self.sftp.open(path, "rb") as file:
            while chunk := file.read(CHUNK):
                sink(chunk)

    def _ensure(self, directory: str) -> None:
        parts = directory.split("/")
        for depth in range(1, len(parts) + 1):
            parent = "/".join(parts[:depth])
            try:
                self.sftp.stat(parent)
            except FileNotFoundError:
                self.sftp.mkdir(parent)

    def move(self, path: str, directory: str) -> None:
        self._ensure(directory)
        # Unlike rename, this replaces a file of the same name.
        self.sftp.posix_rename(path, f"{directory}/{PurePosixPath(path).name}")

    def delete(self, path: str) -> None:
        self.sftp.remove(path)

    def write(self, path: str, file: IO[bytes]) -> None:
        """Under another name until it is complete, so that nobody reads half a file."""
        self._ensure(str(PurePosixPath(path).parent))
        self.sftp.putfo(file, f"{path}.part")
        self.sftp.posix_rename(f"{path}.part", path)


@contextmanager
def connect(source: Endpoint) -> Iterator[RemoteServer]:
    if source.protocol == "ftp":
        from airflow.providers.ftp.hooks.ftp import FTPHook

        with FTPHook(ftp_conn_id=source.name) as hook:
            yield FtpServer(hook.get_conn())
    else:
        from airflow.providers.sftp.hooks.sftp import SFTPHook

        with SFTPHook(ssh_conn_id=source.name).get_managed_conn() as sftp:
            yield SftpServer(sftp)
