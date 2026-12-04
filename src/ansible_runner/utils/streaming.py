# pylint: disable=R0914

import contextlib
import hashlib
import io
import time
import tempfile
import zipfile
import os
import json
import sys
import stat
from pathlib import Path

from .base64io import Base64IO


def _add_directory_to_zip(archive: zipfile.ZipFile, source_directory: str) -> None:
    """Add the contents of ``source_directory`` to an open zip archive.

    Symlinks are stored as symlink entries and FIFOs are skipped (opening a
    pipe would hang), matching the historical transmit behavior.
    """
    if source_directory:
        for dirpath, dirs, files in os.walk(source_directory):
            relpath = os.path.relpath(dirpath, source_directory)
            if relpath == ".":
                relpath = ""
            for fname in files + dirs:
                full_path = os.path.join(dirpath, fname)
                # Magic to preserve symlinks
                if os.path.islink(full_path):
                    archive_relative_path = os.path.relpath(dirpath, source_directory)
                    file_relative_path = os.path.join(archive_relative_path, fname)
                    zip_info = zipfile.ZipInfo(file_relative_path)
                    zip_info.create_system = 3
                    permissions = 0o777
                    permissions |= 0xA000
                    zip_info.external_attr = permissions << 16
                    archive.writestr(zip_info, os.readlink(full_path))
                elif stat.S_ISFIFO(os.stat(full_path).st_mode):
                    # skip any pipes, as python hangs when attempting
                    # to open them.
                    # i.e. ssh_key_data that was never cleaned up
                    continue
                else:
                    archive.write(
                        os.path.join(dirpath, fname), arcname=os.path.join(relpath, fname)
                    )


def build_directory_archive(source_directory: str) -> tuple[str, int, str]:
    """Build a deflated zip of ``source_directory`` in a temporary file.

    Returns ``(archive_path, size_bytes, sha256_hex)``.  The caller owns the
    temporary file and is responsible for unlinking it.
    """
    fd, archive_path = tempfile.mkstemp(prefix='ansible-runner-dir-', suffix='.zip')
    os.close(fd)
    try:
        with zipfile.ZipFile(
            archive_path, "w", compression=zipfile.ZIP_DEFLATED, allowZip64=True, strict_timestamps=False
        ) as archive:
            _add_directory_to_zip(archive, source_directory)

        zip_size = Path(archive_path).stat().st_size
        digest = hashlib.sha256()
        with open(archive_path, "rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
        return archive_path, zip_size, digest.hexdigest()
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(archive_path)
        raise


def stream_archive(archive_path: str, zip_size: int, stream: io.FileIO) -> None:
    """Write a ``{"zipfile": zip_size}`` header followed by the base64 archive."""
    with open(archive_path, "rb") as source:
        if getattr(stream, "name", None) == "<stdout>":
            target = sys.stdout.buffer
        else:
            target = stream
        target.write(json.dumps({"zipfile": zip_size}).encode("utf-8") + b"\n")
        target.flush()
        with Base64IO(target) as encoded_target:
            for line in source:
                encoded_target.write(line)


def stream_dir(source_directory: str, stream: io.FileIO) -> None:
    archive_path, zip_size, _ = build_directory_archive(source_directory)
    try:
        stream_archive(archive_path, zip_size, stream)
    finally:
        with contextlib.suppress(OSError):
            os.unlink(archive_path)


def _extract_zip_archive(archive: zipfile.ZipFile, target_directory: str) -> None:
    # Fancy extraction in order to preserve permissions
    # AWX relies on the execution bit, in particular, for inventory
    # https://www.burgundywall.com/post/preserving-file-perms-with-python-zipfile-module
    for info in archive.infolist():
        out_path = os.path.join(target_directory, info.filename)

        perms = info.external_attr >> 16
        mode = stat.filemode(perms)

        is_symlink = mode[:1] == 'l'
        if os.path.exists(out_path):
            if is_symlink:
                os.remove(out_path)
            elif stat.S_ISFIFO(os.stat(out_path).st_mode):
                # remove any pipes, as python hangs when attempting
                # to open them.
                # i.e. ssh_key_data that was never cleaned up
                os.remove(out_path)
                continue
            elif os.path.isdir(out_path):
                # Special case, the important dirs were pre-created so don't try to chmod them
                continue

        archive.extract(info.filename, path=target_directory)

        # Fancy logic to preserve modification times
        # AWX uses modification times to determine if new facts were written for a host
        # https://stackoverflow.com/questions/9813243/extract-files-from-zip-file-and-retain-mod-date
        date_time = time.mktime(info.date_time + (0, 0, -1))
        os.utime(out_path, times=(date_time, date_time))

        if is_symlink:
            with open(out_path) as fd:
                link = fd.read()
            os.remove(out_path)
            os.symlink(link, out_path)
        else:
            os.chmod(out_path, perms)


def extract_archive(archive_path: str, target_directory: str) -> None:
    """Extract a zip archive previously staged by the authenticated worker."""
    with zipfile.ZipFile(archive_path, "r") as archive:
        _extract_zip_archive(archive, target_directory)


def unstream_dir(stream: io.FileIO, length: int, target_directory: str) -> None:
    # NOTE: caller needs to process exceptions
    with tempfile.NamedTemporaryFile() as tmp:
        with open(tmp.name, "wb") as target:
            with Base64IO(stream) as source:
                remaining = length
                chunk_size = 1024 * 1000  # 1 MB
                while remaining != 0:
                    chunk_size = min(chunk_size, remaining)

                    data = source.read(chunk_size)
                    target.write(data)

                    remaining -= chunk_size

        extract_archive(tmp.name, target_directory)
