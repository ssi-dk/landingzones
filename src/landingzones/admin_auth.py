"""Runtime-local credentials for the protected monitoring administration view."""

import base64
import binascii
import hashlib
import hmac
import os
import re
import stat


ADMIN_CHALLENGE = 'Basic realm="Landing Zones admin", charset="UTF-8"'
PASSWORD_ITERATIONS = 600_000
PASSWORD_VERIFIER = re.compile(rb'pbkdf2-sha256\$600000\$([0-9a-f]{32})\$([0-9a-f]{64})')


def read_credential(path, *, password):
    if path is None:
        return None
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.geteuid():
            raise ValueError('Monitoring credential must be private and owned by the service account')
        value = stream.read(513).strip()
    if password:
        match = PASSWORD_VERIFIER.fullmatch(value)
        if not match:
            raise ValueError('Invalid monitoring admin password verifier')
        return tuple(bytes.fromhex(part.decode('ascii')) for part in match.groups())
    if not re.fullmatch(rb'[A-Za-z0-9_-]{32,128}', value):
        raise ValueError('Monitoring admin token must contain 32–128 URL-safe characters')
    return value


def auth_matches(credential, authorization, *, password, browser):
    scheme, _, value = authorization.partition(' ')
    if scheme.lower() == 'bearer':
        return not password and not browser and hmac.compare_digest(credential, value.encode('utf-8'))
    if scheme.lower() != 'basic' or len(value) > 352:
        return False
    try:
        username, separator, candidate = base64.b64decode(value, validate=True).partition(b':')
    except (ValueError, binascii.Error):
        return False
    if username != b'admin' or not separator or not 1 <= len(candidate) <= 256:
        return False
    if password:
        salt, expected = credential
        received = hashlib.pbkdf2_hmac('sha256', candidate, salt, PASSWORD_ITERATIONS)
        return hmac.compare_digest(received, expected)
    return hmac.compare_digest(credential, candidate)
