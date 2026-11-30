"""Filesystem operations for rsync routes, run by a standard-library SSH helper."""

import base64
from contextlib import contextmanager, suppress
import ctypes
import errno
import fcntl
import hashlib
import json
import os
import posixpath
import select
import stat
import subprocess
import sys
from time import monotonic
from types import SimpleNamespace


def components(path):
    if path == '/':
        return []
    parts = path.split('/')
    if parts[0] or not parts[1:] or any(part in ('', '.', '..') for part in parts[1:]):
        raise ValueError('Expected an absolute path without traversal')
    if any(char in path for char in '\x00\n\r'):
        raise ValueError('Control characters in a path are unsupported')
    return parts[1:]


@contextmanager
def parent_directory(path):
    parts = components(path)
    flags = getattr(os, 'O_PATH', os.O_RDONLY) | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open('/', flags)
    try:
        for part in parts[:-1]:
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd, parts[-1] if parts else '.'
    finally:
        os.close(fd)


@contextmanager
def open_regular(parent, name, flags):
    fd = os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=parent)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError('Expected a regular file')
        yield fd
    finally:
        os.close(fd)


def attributes(info):
    return {'st_mode': info.st_mode, 'st_size': info.st_size,
            'st_uid': info.st_uid, 'st_gid': info.st_gid}


def rename(source_parent, source, target_parent, target):
    info = os.stat(source, dir_fd=source_parent, follow_symlinks=False)
    if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
        raise ValueError('Expected a regular file or directory to publish')
    libc = ctypes.CDLL(None, use_errno=True)
    native_rename = None
    if hasattr(libc, 'renameat2'):
        native_rename, no_replace = libc.renameat2, 1
    elif sys.platform == 'darwin' and hasattr(libc, 'renameatx_np'):
        native_rename, no_replace = libc.renameatx_np, 4
    if native_rename is not None:
        if native_rename(source_parent, os.fsencode(source), target_parent, os.fsencode(target), no_replace) == 0:
            return
        code = ctypes.get_errno()
        if code not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
            raise OSError(code, os.strerror(code))
    if stat.S_ISREG(info.st_mode):
        os.link(source, target, src_dir_fd=source_parent, dst_dir_fd=target_parent, follow_symlinks=False)
        try:
            os.unlink(source, dir_fd=source_parent)
        except OSError:
            with suppress(OSError):
                os.unlink(target, dir_fd=target_parent)
            raise
        return
    # Match the standard SFTP directory rename on filesystems such as NFS.
    # Serialize Landing Zones publishers using the shared private stage parent.
    with open_regular(source_parent, '.publication.lock', os.O_CREAT | os.O_RDWR) as lock:
        lock_info = os.fstat(lock)
        if lock_info.st_uid != os.geteuid() or lock_info.st_nlink != 1:
            raise ValueError('Expected an owned, private publication lock')
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            os.stat(target, dir_fd=target_parent, follow_symlinks=False)
        except FileNotFoundError:
            os.rename(source, target, src_dir_fd=source_parent, dst_dir_fd=target_parent)
        else:
            raise FileExistsError(errno.EEXIST, 'Destination already exists')


def run_operation(root, request):
    action, path = request['action'], request['path']
    roots = (root, posixpath.join(posixpath.dirname(root), '.landingzones-staging-' + posixpath.basename(root)))
    def checked(candidate):
        components(candidate)
        if not any(candidate == allowed or candidate.startswith(allowed.rstrip('/') + '/') for allowed in roots):
            raise ValueError('Path is outside the configured queue and its private stage')
        return candidate

    with parent_directory(checked(path)) as (parent, name):
        if action == 'stat':
            return attributes(os.stat(name, dir_fd=parent, follow_symlinks=False))
        if action in ('list', 'sync'):
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            try:
                if action == 'list':
                    return [dict(attributes(os.stat(entry, dir_fd=fd, follow_symlinks=False)), filename=entry)
                            for entry in os.listdir(fd)]
                os.fsync(fd)
            finally:
                os.close(fd)
            return None
        if action == 'mkdir':
            os.mkdir(name, mode=0o700, dir_fd=parent)
        elif action == 'rmdir':
            os.rmdir(name, dir_fd=parent)
        elif action == 'remove':
            os.unlink(name, dir_fd=parent)
        elif action == 'rename':
            with parent_directory(checked(request['destination'])) as (target_parent, target):
                rename(parent, name, target_parent, target)
        elif action in ('read', 'digest'):
            with open_regular(parent, name, os.O_RDONLY) as fd, os.fdopen(os.dup(fd), 'rb') as handle:
                if action == 'read':
                    limit = request.get('limit')
                    return base64.b64encode(handle.read(limit if limit is not None else -1)).decode('ascii')
                sha256 = hashlib.sha256()
                for block in iter(lambda: handle.read(1024 * 1024), b''):
                    sha256.update(block)
                return sha256.hexdigest()
        elif action == 'write':
            flags = os.O_WRONLY | os.O_CREAT | (os.O_EXCL if request['exclusive'] else 0)
            with open_regular(parent, name, flags) as fd, os.fdopen(os.dup(fd), 'wb') as handle:
                os.ftruncate(fd, 0)
                handle.write(base64.b64decode(request['data'], validate=True))
        else:
            raise ValueError('Unknown filesystem operation')
    return None


def serve():
    root, = sys.argv[1:]
    components(root)
    for line in sys.stdin.buffer:
        try:
            result = {'value': run_operation(root, json.loads(line))}
        except OSError as exc:
            result = {'errno': exc.errno or errno.EIO, 'error': exc.strerror or str(exc)}
        except (KeyError, ValueError) as exc:
            result = {'error': str(exc)}
        print(json.dumps(result), flush=True)


class SSHFilesystem:
    def __init__(self, process, timeout=300):
        self.process = process
        self.timeout = timeout
        self.pending = bytearray()

    def close(self):
        with suppress(OSError):
            self.process.stdin.close()
        self.process.stdout.close()
        try:
            self.process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()

    def request(self, action, path, **fields):
        message = json.dumps(dict(action=action, path=posixpath.normpath(path), **fields)).encode() + b'\n'
        try:
            self.process.stdin.write(message)
            self.process.stdin.flush()
        except BrokenPipeError as exc:
            raise OSError('SSH filesystem helper disconnected') from exc
        deadline = monotonic() + self.timeout
        while b'\n' not in self.pending:
            remaining = max(0, deadline - monotonic())
            if not select.select([self.process.stdout], [], [], remaining)[0]:
                raise TimeoutError('SSH filesystem helper timed out')
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise OSError('SSH filesystem helper disconnected')
            self.pending.extend(chunk)
        response, _, self.pending = self.pending.partition(b'\n')
        reply = json.loads(response)
        if 'errno' in reply:
            raise OSError(reply['errno'], reply['error'])
        if 'error' in reply:
            raise ValueError(reply['error'])
        return reply['value']

    def lstat(self, path):
        return SimpleNamespace(**self.request('stat', path))

    def listdir_attr(self, path):
        return [SimpleNamespace(**entry) for entry in self.request('list', path)]

    def mkdir(self, path, mode=0o700):
        if mode != 0o700:
            raise ValueError('SSH helper creates private directories only')
        self.request('mkdir', path)

    def rmdir(self, path):
        self.request('rmdir', path)

    def remove(self, path):
        self.request('remove', path)

    def rename(self, source, destination):
        self.request('rename', source, destination=posixpath.normpath(destination))


if __name__ == '__main__':
    serve()
