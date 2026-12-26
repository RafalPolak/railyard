"""The adapters against fakes that behave like vsftpd and OpenSSH do."""

import io
import stat
from ftplib import error_perm
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from railyard_airflow.hooks import remote
from railyard_airflow.logic import sources
from railyard_airflow.logic.completeness import RemoteFile

SOURCES = {
    source.name: source
    for source in sources.load(Path(__file__).parents[2] / "dags/config/sources.yaml")
}


class FakeFtp:
    def __init__(self, files, directories=("outbox",)):
        self.files = dict(files)
        self.directories = set(directories)

    def nlst(self, directory):
        inside = [path for path in self.files if path.rpartition("/")[0] == directory]
        return inside + [d for d in self.directories if d.rpartition("/")[0] == directory]

    def size(self, path):
        if path not in self.files:
            raise error_perm("550 Could not get file size.")
        return len(self.files[path])

    def voidcmd(self, command):
        return "213 20260327100000" if command.startswith("MDTM") else "200 ok"

    def retrbinary(self, command, sink, blocksize):
        sink(self.files[command.removeprefix("RETR ")])

    def mkd(self, directory):
        if directory in self.directories:
            raise error_perm("550 Create directory operation failed.")
        self.directories.add(directory)

    def rename(self, path, target):
        if target.rpartition("/")[0] not in self.directories:
            raise error_perm("550 Rename failed.")
        self.files[target] = self.files.pop(path)

    def delete(self, path):
        del self.files[path]

    def storbinary(self, command, file, blocksize):
        self.files[command.removeprefix("STOR ")] = file.read()


class FakeSftp:
    def __init__(self, files):
        self.ftp = FakeFtp(files)

    def listdir_attr(self, directory):
        def entry(path, mode, size=0):
            name = path.rpartition("/")[2]
            return SimpleNamespace(filename=name, st_mode=mode, st_size=size, st_mtime=1774605600)

        files = self.ftp.files
        inside = [path for path in files if path.rpartition("/")[0] == directory]
        return [entry(p, stat.S_IFREG, len(files[p])) for p in inside] + [
            entry(f"{directory}/old", stat.S_IFDIR)
        ]

    def open(self, path, mode):
        import io

        return io.BytesIO(self.ftp.files[path])

    def stat(self, path):
        if path not in self.ftp.directories:
            raise FileNotFoundError(path)

    def mkdir(self, path):
        self.ftp.mkd(path)

    def posix_rename(self, path, target):
        self.ftp.rename(path, target)

    def remove(self, path):
        self.ftp.delete(path)

    def putfo(self, file, path):
        self.ftp.files[path] = file.read()


FILES = {"outbox/a.xml": b"one", "outbox/b.xml": b"three"}


@pytest.fixture(params=["ftp", "sftp"])
def server(request):
    if request.param == "ftp":
        return remote.FtpServer(FakeFtp(FILES, ("outbox", "outbox/old")))
    return remote.SftpServer(FakeSftp(FILES))


def test_listing_has_files_with_size_and_time_in_utc(server):
    when = "2026-03-27T10:00:00+00:00"
    assert server.list("outbox") == [
        RemoteFile("outbox/a.xml", 3, when),
        RemoteFile("outbox/b.xml", 5, when),
    ]


def test_reading_moving_and_deleting(server):
    chunks = []
    server.read("outbox/b.xml", chunks.append)
    assert b"".join(chunks) == b"three"
    server.move("outbox/a.xml", "archive/2026/03/27")
    server.move("outbox/b.xml", "archive/2026/03/27")  # the folder is there already
    assert server.list("outbox") == []
    server.delete("archive/2026/03/27/a.xml")
    chunks.clear()
    server.read("archive/2026/03/27/b.xml", chunks.append)
    assert chunks == [b"three"]


def test_ftp_connection_is_closed():
    with mock.patch("airflow.providers.ftp.hooks.ftp.FTPHook") as hook:
        hook.return_value.__enter__.return_value.get_conn.return_value = FakeFtp(FILES)
        with remote.connect(SOURCES["ftp_partner_a"]) as server:
            assert len(server.list("outbox")) == 2
    hook.assert_called_once_with(ftp_conn_id="ftp_partner_a")
    hook.return_value.__exit__.assert_called_once()


def test_sftp_connection_is_managed_by_the_hook():
    with mock.patch("airflow.providers.sftp.hooks.sftp.SFTPHook") as hook:
        managed = hook.return_value.get_managed_conn
        managed.return_value.__enter__.return_value = FakeSftp(FILES)
        with remote.connect(SOURCES["sftp_infra_manager"]) as server:
            assert len(server.list("outbox")) == 2
        managed.return_value.__exit__.assert_called_once()


@pytest.mark.parametrize("kind", [remote.FtpServer, remote.SftpServer])
def test_a_file_has_its_name_only_when_it_is_complete(kind):
    raw = FakeFtp({}) if kind is remote.FtpServer else FakeSftp({})
    files = raw.files if kind is remote.FtpServer else raw.ftp.files
    kind(raw).write("inbox/a.zip", io.BytesIO(b"content"))
    assert files == {"inbox/a.zip": b"content"}


def test_a_directory_that_does_not_exist_is_empty():
    ftp, sftp = FakeFtp({}), FakeSftp({})
    ftp.nlst = mock.Mock(side_effect=error_perm("550 No such directory."))
    sftp.listdir_attr = mock.Mock(side_effect=FileNotFoundError)
    assert remote.FtpServer(ftp).list("nowhere") == remote.SftpServer(sftp).list("nowhere") == []
