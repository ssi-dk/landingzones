"""Tar transport for admitted packages. Manifests describe both forms."""
from contextlib import contextmanager
import os
from pathlib import PurePosixPath
import shutil
import stat
import tarfile

from .model import local_root
from .package import is_metadata


ARCHIVE = '.landingzones-payload.tar'


@contextmanager
def payload_file(path, size=None):
    local_root(str(path.parent))
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or (size is not None and info.st_size != size):
            raise ValueError('Archive input differs from the accepted file inventory')
        yield handle, info


def pack(source, destination, accepted, marker, check):
    if ARCHIVE in accepted:
        raise ValueError('Payload already contains the reserved tar transport filename')
    if marker:
        # A readiness marker can be native metadata. Only admitted payload files
        # travel, so a named payload marker is copied separately from the tar.
        with payload_file(source / marker, accepted[marker]['size']) as (handle, info):
            with (destination / marker).open('xb') as output:
                shutil.copyfileobj(handle, output)
            os.utime(destination / marker, ns=(info.st_atime_ns, info.st_mtime_ns))
    with tarfile.open(destination / ARCHIVE, 'x:') as archive:
        for key, entry in sorted(accepted.items()):
            if key == marker:
                continue
            check()
            path = source / key
            member = tarfile.TarInfo(key)
            if entry['kind'] == 'directory':
                local_root(str(path))
                info = path.stat()
                if not stat.S_ISDIR(info.st_mode):
                    raise ValueError('Archive input differs from the accepted directory inventory')
                member.type, member.mode, member.mtime = tarfile.DIRTYPE, 0o700, info.st_mtime
                archive.addfile(member)
            else:
                with payload_file(path, entry['size']) as (handle, info):
                    member.size, member.mode, member.mtime = info.st_size, 0o600, info.st_mtime
                    archive.addfile(member, handle)


def handoff_manifest(receipt, accepted):
    """Validate the tar envelope while allowing pre-existing plain handoffs."""
    envelope = receipt.get('tar_payload') if isinstance(receipt, dict) else None
    if envelope is None and ARCHIVE not in accepted:
        return None
    if not isinstance(envelope, dict) or not isinstance(envelope.get('manifest'), dict):
        raise ValueError('Tar handoff requires a package label with the original payload manifest')
    original, marker = envelope['manifest'], envelope.get('marker')
    if marker is not None and (not isinstance(marker, str) or '/' in marker
                               or marker in ('', '.', '..', ARCHIVE) or is_metadata(marker)
                               or any(char in marker for char in '\x00\n\r')):
        raise ValueError('Invalid tar handoff marker')
    expected = {ARCHIVE, marker} if marker else {ARCHIVE}
    if (set(accepted) != expected or accepted[ARCHIVE]['kind'] != 'file'
            or ARCHIVE in original or not all(isinstance(entry, dict) and entry.get('kind') in ('file', 'directory')
                                              for entry in original.values())
            or (marker and (accepted[marker]['kind'] != 'file' or accepted[marker] != original.get(marker)))):
        raise ValueError('Tar handoff differs from its manifest')
    return {'manifest': original, 'marker': marker}


def unpack(source, destination, envelope, accepted, check):
    expected = envelope['manifest']
    marker = envelope['marker']
    seen = {marker} if marker else set()
    directory_times = []
    with payload_file(source / ARCHIVE, accepted[ARCHIVE]['size']) as (handle, _):
        try:
            with tarfile.open(fileobj=handle, mode='r:') as archive:
                for member in archive:
                    check()
                    key = member.name
                    path = PurePosixPath(key)
                    entry = expected.get(key)
                    if (not key or str(path) != key or path.is_absolute()
                            or any(part in ('.', '..') for part in path.parts)
                            or any(char in key for char in '\x00\n\r')
                            or is_metadata(key) or not entry or key in seen):
                        raise ValueError('Unexpected or unsafe member in tar payload')
                    target = destination / key
                    local_root(str(target))
                    if member.type == tarfile.DIRTYPE and entry.get('kind') == 'directory':
                        target.mkdir(parents=True, exist_ok=True)
                        directory_times.append((target, member.mtime))
                    elif (member.type in (tarfile.REGTYPE, tarfile.AREGTYPE)
                          and entry.get('kind') == 'file' and member.size == entry.get('size')):
                        target.parent.mkdir(parents=True, exist_ok=True)
                        with archive.extractfile(member) as content:
                            write_staged_file(target, content, member.mtime, check)
                    else:
                        raise ValueError('Tar member differs from the accepted payload inventory')
                    seen.add(key)
        except tarfile.TarError as exc:
            raise ValueError('Invalid tar payload') from exc
    if seen != set(expected):
        raise ValueError('Tar payload is missing accepted entries')
    if marker:
        with payload_file(source / marker, accepted[marker]['size']) as (handle, info):
            write_staged_file(destination / marker, handle, info.st_mtime, check)
    for path, timestamp in reversed(directory_times):
        os.utime(path, (timestamp, timestamp))


def write_staged_file(path, content, timestamp, check):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, 'wb') as output:
        info = os.fstat(output.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid():
            raise ValueError('Expected an owned regular file in private staging')
        output.truncate(0)
        while chunk := content.read(1024 * 1024):
            check()
            output.write(chunk)
        output.flush()
        os.utime(output.fileno(), (timestamp, timestamp))
