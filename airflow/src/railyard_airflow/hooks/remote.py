"""FTP and SFTP servers behind one small interface."""

from __future__ import annotations

import logging
import stat
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from ftplib import FTP, error_perm
from pathlib import PurePosixPath
from typing import IO, Any, Protocol

from railyard_airflow.logic.completeness import RemoteFile

log = logging.getLogger(__name__)

CHUNK = 64 * 1024


class RemoteServer(Protocol):
    """What receiving needs from a file server. Paths are relative to the login directory."""

    def list(self, directory: str) -> list[RemoteFile]:
        """The files of one directory. A directory that does not exist is empty."""

    def read(self, path: str, sink: Callable[[bytes], Any]) -> None:
        """Hands over the content piece by piece, so that large files need little memory."""

    def move(self, path: str, directory: str) -> None:
        """Into another directory, which is created if necessary."""

    def delete(self, path: str) -> None:
        """Removes one file."""

    def write(self, path: str, file: IO[bytes]) -> None:
        """Under another name until it is complete, so that nobody reads half a file."""


class Endpoint(Protocol):
    """A server that we know: its name is the id of its connection."""

    @property
    def name(self) -> str:
        """The id of the connection."""

    @property
    def protocol(self) -> str:
        """``ftp`` or ``sftp``."""


class FtpServer:
    """``RemoteServer`` in FTP commands that every server understands."""

    def __init__(self, ftp: FTP) -> None:
        self.ftp = ftp
        # SIZE is only defined for binary mode
        ftp.voidcmd("TYPE I")

    def list(self, directory: str) -> list[RemoteFile]:
        """NLST, then SIZE and MDTM per file. LIST has no fixed format and vsftpd has no MLSD."""
        found = []
        try:
            names = self.ftp.nlst(directory)
        except error_perm as refused:
            # Some servers say so if a directory is empty or missing. If it is something else,
            # only the log shows it, until ry15 misses the files of this partner.
            log.info("%s is empty or not readable: %s", directory, refused)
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
        """Raises if the connection breaks: the last word of the server is missing then."""
        self.ftp.retrbinary(f"RETR {path}", sink, CHUNK)

    def _ensure(self, directory: str) -> None:
        """FTP can only create one level at a time, and cannot tell whether it is there already."""
        parts = directory.split("/")
        for depth in range(1, len(parts) + 1):
            with suppress(error_perm):  # it is there already; if not, the next command says so
                self.ftp.mkd("/".join(parts[:depth]))

    def move(self, path: str, directory: str) -> None:
        """A rename on the server. Nothing is transferred."""
        self._ensure(directory)
        self.ftp.rename(path, f"{directory}/{PurePosixPath(path).name}")

    def delete(self, path: str) -> None:
        """Removes one file."""
        self.ftp.delete(path)

    def write(self, path: str, file: IO[bytes]) -> None:
        """Under another name until it is complete, so that nobody reads half a file."""
        self._ensure(str(PurePosixPath(path).parent))
        self.ftp.storbinary(f"STOR {path}.part", file, CHUNK)
        self.ftp.rename(f"{path}.part", path)


class SftpServer:
    """``RemoteServer`` over SSH."""

    def __init__(self, sftp: Any) -> None:
        self.sftp = sftp

    def list(self, directory: str) -> list[RemoteFile]:
        """One question is enough: the answer has names, sizes and times."""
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
        """Piece by piece."""
        with self.sftp.open(path, "rb") as file:
            while chunk := file.read(CHUNK):
                sink(chunk)

    def _ensure(self, directory: str) -> None:
        """Creates what is missing, from the top."""
        parts = directory.split("/")
        for depth in range(1, len(parts) + 1):
            parent = "/".join(parts[:depth])
            try:
                self.sftp.stat(parent)
            except FileNotFoundError:
                self.sftp.mkdir(parent)

    def move(self, path: str, directory: str) -> None:
        """A rename on the server. Nothing is transferred."""
        self._ensure(directory)
        # Unlike rename, this replaces a file of the same name.
        self.sftp.posix_rename(path, f"{directory}/{PurePosixPath(path).name}")

    def delete(self, path: str) -> None:
        """Removes one file."""
        self.sftp.remove(path)

    def write(self, path: str, file: IO[bytes]) -> None:
        """Under another name until it is complete, so that nobody reads half a file."""
        self._ensure(str(PurePosixPath(path).parent))
        self.sftp.putfo(file, f"{path}.part")
        self.sftp.posix_rename(f"{path}.part", path)


@contextmanager
def connect(source: Endpoint) -> Iterator[RemoteServer]:
    """Logs in, and out again at the end of the block. SFTP servers have to prove who they are."""
    log.info("connecting to %s over %s", source.name, source.protocol)
    if source.protocol == "ftp":
        from airflow.providers.ftp.hooks.ftp import FTPHook

        with FTPHook(ftp_conn_id=source.name) as hook:
            yield FtpServer(hook.get_conn())
    else:
        from airflow.providers.sftp.hooks.sftp import SFTPHook

        with SFTPHook(ssh_conn_id=source.name).get_managed_conn() as sftp:
            yield SftpServer(sftp)
