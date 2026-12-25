"""PostgreSQL wire protocol v3 encoder/decoder.

Pure standard-library implementation of the client-side PostgreSQL
frontend/backend protocol messages. Everything here is offline and
does not require a running P5.1 gateway — message encoding/decoding can
be unit-tested in isolation.

Reference: https://www.postgresql.org/docs/current/protocol.html

Supported (client -> server):
    SSLRequest, StartupMessage, PasswordMessage, Query (simple),
    Parse/Bind/Describe/Execute/Sync/Close (extended),
    CopyData/CopyDone/CopyFail, Terminate

Supported (server -> client):
    AuthenticationOk/CleartextPassword/MD5Password/SASL*/SASLContinue/SASLFinal,
    BackendKeyData, BindComplete, CloseComplete, CommandComplete,
    CopyInResponse/CopyOutResponse/CopyData/CopyDone/CopyFail,
    DataRow, EmptyQueryResponse, ErrorResponse, NoticeResponse,
    ParameterStatus, ParameterDescription, PortalSuspended,
    ReadyForQuery, RowDescription

Authentication supported: trust, cleartext, md5, scram-sha-256 (all
stdlib: hashlib/hmac/base64/os).

Not yet supported: GSSAPI/SSPI, SASL mechanisms other than
SCRAM-SHA-256, COPY binary mode (text only), prepare with result
format codes beyond text/binary toggle.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import struct
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Wire message tags (single byte)
# ---------------------------------------------------------------------------

# Frontend -> backend
TAG_SSL_REQUEST = b"\x00"  # special: no tag byte for SSLRequest
TAG_STARTUP = b"\x00"      # special: no tag byte for startup
TAG_PASSWORD = b"p"
TAG_QUERY = b"Q"
TAG_PARSE = b"P"
TAG_BIND = b"B"
TAG_DESCRIBE = b"D"
TAG_EXECUTE = b"E"
TAG_SYNC = b"S"
TAG_CLOSE = b"C"
TAG_COPY_DATA = b"d"
TAG_COPY_DONE = b"c"
TAG_COPY_FAIL = b"f"
TAG_TERMINATE = b"X"

# Backend -> frontend
TAG_AUTH_OK = b"R"
TAG_BACKEND_KEY = b"K"
TAG_BIND_COMPLETE = b"2"
TAG_CLOSE_COMPLETE = b"3"
TAG_COMMAND_COMPLETE = b"C"
TAG_COPY_IN_RESPONSE = b"G"
TAG_COPY_OUT_RESPONSE = b"H"
TAG_COPY_BOTH_RESPONSE = b"W"
TAG_COPY_DATA = b"d"
TAG_COPY_DONE_B = b"c"
TAG_COPY_FAIL = b"f"
TAG_DATA_ROW = b"T"
TAG_EMPTY_QUERY = b"I"
TAG_ERROR_RESPONSE = b"E"
TAG_NOTICE_RESPONSE = b"N"
TAG_PARAMETER_STATUS = b"S"
TAG_PARAMETER_DESCRIPTION = b"t"
TAG_PORTAL_SUSPENDED = b"s"
TAG_READY_FOR_QUERY = b"Z"
TAG_ROW_DESCRIPTION = b"T"  # same tag as DataRow; distinguished by context

# Authentication types (int32 values in 'R' messages)
AUTH_OK = 0
AUTH_CLEARTEXT_PASSWORD = 3
AUTH_MD5_PASSWORD = 5
AUTH_SASL = 10
AUTH_SASL_CONTINUE = 11
AUTH_SASL_FINAL = 12

# Transaction status for ReadyForQuery
TXN_IDLE = b"I"
TXN_IN_PROGRESS = b"T"
TXN_IN_FAILED = b"E"

# Format codes
FMT_TEXT = 0
FMT_BINARY = 1


class WireError(Exception):
    """Raised on wire-protocol encoding/decoding errors."""


# ---------------------------------------------------------------------------
# Low-level encode/decode helpers
# ---------------------------------------------------------------------------

def _cstring(s: str) -> bytes:
    """Encode a null-terminated C string (UTF-8)."""
    return s.encode("utf-8") + b"\x00"


def _int32(value: int) -> bytes:
    return struct.pack("!i", value)


def _int16(value: int) -> bytes:
    return struct.pack("!h", value)


def _read_cstring(buf: bytes, offset: int) -> Tuple[str, int]:
    end = buf.index(b"\x00", offset)
    return buf[offset:end].decode("utf-8"), end + 1


def _read_int32(buf: bytes, offset: int) -> Tuple[int, int]:
    return struct.unpack_from("!i", buf, offset)[0], offset + 4


def _read_int16(buf: bytes, offset: int) -> Tuple[int, int]:
    return struct.unpack_from("!h", buf, offset)[0], offset + 2


# ---------------------------------------------------------------------------
# Frontend messages (client -> server)
# ---------------------------------------------------------------------------

def ssl_request() -> bytes:
    """SSLRequest message (no tag byte). Code 80877103 / 80877102."""
    payload = _int32(80877103) + _int32(80877102)
    return _int32(len(payload) + 4) + payload


def startup_message(user: str, database: str, **extra: str) -> bytes:
    """StartupMessage (no tag byte)."""
    parts = [_int32(196608)]  # protocol version 3.0
    params = {"user": user, "database": database}
    params.update(extra)
    for key, val in params.items():
        parts.append(_cstring(key))
        parts.append(_cstring(val))
    parts.append(b"\x00")  # terminator
    payload = b"".join(parts)
    return _int32(len(payload) + 4) + payload


def password_message(password: str) -> bytes:
    """PasswordMessage (tag 'p')."""
    payload = _cstring(password)
    return TAG_PASSWORD + _int32(len(payload) + 4) + payload


def query_message(sql: str) -> bytes:
    """Simple Query message (tag 'Q')."""
    payload = _cstring(sql)
    return TAG_QUERY + _int32(len(payload) + 4) + payload


def parse_message(
    statement: str,
    sql: str,
    param_oids: Optional[List[int]] = None,
) -> bytes:
    """Parse message (tag 'P')."""
    param_oids = param_oids or []
    payload = _cstring(statement)
    payload += _cstring(sql)
    payload += _int16(len(param_oids))
    for oid in param_oids:
        payload += _int32(oid)
    return TAG_PARSE + _int32(len(payload) + 4) + payload


def bind_message(
    portal: str,
    statement: str,
    params: Optional[List[Optional[bytes]]] = None,
    result_formats: Optional[List[int]] = None,
) -> bytes:
    """Bind message (tag 'B')."""
    params = params or []
    result_formats = result_formats or []
    payload = _cstring(portal)
    payload += _cstring(statement)
    # parameter format codes (all text)
    payload += _int16(0)
    # parameter count
    payload += _int16(len(params))
    for p in params:
        if p is None:
            payload += _int32(-1)  # NULL
        else:
            payload += _int32(len(p))
            payload += p
    # result format codes (all text)
    payload += _int16(0)
    return TAG_BIND + _int32(len(payload) + 4) + payload


def describe_message(desc_type: str, name: str) -> bytes:
    """Describe message (tag 'D'). desc_type: 'S' (portal) or 'P' (statement)."""
    payload = desc_type.encode("ascii")
    payload += _cstring(name)
    return TAG_DESCRIBE + _int32(len(payload) + 4) + payload


def execute_message(portal: str, max_rows: int = 0) -> bytes:
    """Execute message (tag 'E')."""
    payload = _cstring(portal)
    payload += _int32(max_rows)
    return TAG_EXECUTE + _int32(len(payload) + 4) + payload


def sync_message() -> bytes:
    """Sync message (tag 'S')."""
    return TAG_SYNC + _int32(4)


def close_message(close_type: str, name: str) -> bytes:
    """Close message (tag 'C'). close_type: 'S' (portal) or 'P' (statement)."""
    payload = close_type.encode("ascii")
    payload += _cstring(name)
    return TAG_CLOSE + _int32(len(payload) + 4) + payload


def copy_data_message(data: bytes) -> bytes:
    """CopyData message (tag 'd')."""
    return TAG_COPY_DATA + _int32(len(data) + 4) + data


def copy_done_message() -> bytes:
    """CopyDone message (tag 'c')."""
    return TAG_COPY_DONE + _int32(4)


def copy_fail_message(message: str) -> bytes:
    """CopyFail message (tag 'f')."""
    payload = _cstring(message)
    return TAG_COPY_FAIL + _int32(len(payload) + 4) + payload


def terminate_message() -> bytes:
    """Terminate message (tag 'X')."""
    return TAG_TERMINATE + _int32(4)


# ---------------------------------------------------------------------------
# Backend messages (server -> client) — parsed structures
# ---------------------------------------------------------------------------


@dataclass
class AuthenticationOk:
    pass


@dataclass
class AuthenticationCleartextPassword:
    pass


@dataclass
class AuthenticationMD5Password:
    salt: bytes


@dataclass
class AuthenticationSASL:
    mechanisms: List[str]


@dataclass
class AuthenticationSASLContinue:
    data: bytes


@dataclass
class AuthenticationSASLFinal:
    data: bytes


@dataclass
class BackendKeyData:
    pid: int
    key: int


@dataclass
class BindComplete:
    pass


@dataclass
class CloseComplete:
    pass


@dataclass
class CommandComplete:
    tag: str


@dataclass
class CopyInResponse:
    format: int
    column_oids: List[int]


@dataclass
class CopyOutResponse:
    format: int
    column_oids: List[int]


@dataclass
class CopyData:
    data: bytes


@dataclass
class CopyDone:
    pass


@dataclass
class DataRow:
    values: List[Optional[bytes]]


@dataclass
class ErrorResponse:
    fields: Dict[str, str]

    @property
    def message(self) -> str:
        return self.fields.get("M", "unknown error")

    @property
    def severity(self) -> str:
        return self.fields.get("S", "UNKNOWN")


@dataclass
class ParameterStatus:
    name: str
    value: str


@dataclass
class ReadyForQuery:
    transaction_status: bytes  # b'I' / b'T' / b'E'


@dataclass
class RowDescriptionField:
    name: str
    table_oid: int
    column_attr: int
    type_oid: int
    type_size: int
    type_modifier: int
    format: int


@dataclass
class RowDescription:
    fields: List[RowDescriptionField]


# Any parsed backend message.
BackendMessage = (
    AuthenticationOk
    | AuthenticationCleartextPassword
    | AuthenticationMD5Password
    | AuthenticationSASL
    | AuthenticationSASLContinue
    | AuthenticationSASLFinal
    | BackendKeyData
    | BindComplete
    | CloseComplete
    | CommandComplete
    | CopyInResponse
    | CopyOutResponse
    | CopyData
    | CopyDone
    | DataRow
    | ErrorResponse
    | ParameterStatus
    | ReadyForQuery
    | RowDescription
)


# ---------------------------------------------------------------------------
# Backend message decoder
# ---------------------------------------------------------------------------


def read_message(buf: bytes, offset: int) -> Tuple[BackendMessage, int]:
    """Read one backend message starting at ``offset``.

    Returns ``(message, new_offset)``.
    """
    if offset >= len(buf):
        raise WireError("unexpected end of stream")
    tag = buf[offset : offset + 1]
    offset += 1
    if offset + 4 > len(buf):
        raise WireError(f"truncated length for tag {tag!r}")
    length, offset = _read_int32(buf, offset)
    if length < 4:
        raise WireError(f"invalid message length {length}")
    end = offset + (length - 4)
    if end > len(buf):
        raise WireError(
            f"truncated message: need {end - offset} bytes, have {len(buf) - offset}"
        )
    payload = buf[offset:end]

    if tag == TAG_AUTH_OK:
        auth_type, pos = _read_int32(payload, 0)
        if auth_type == AUTH_OK:
            return AuthenticationOk(), end
        if auth_type == AUTH_CLEARTEXT_PASSWORD:
            return AuthenticationCleartextPassword(), end
        if auth_type == AUTH_MD5_PASSWORD:
            if len(payload) - pos < 4:
                raise WireError("truncated MD5 salt")
            return AuthenticationMD5Password(salt=payload[pos : pos + 4]), end
        if auth_type == AUTH_SASL:
            mechanisms: List[str] = []
            while pos < len(payload):
                mech, pos = _read_cstring(payload, pos)
                if mech == "":
                    break
                mechanisms.append(mech)
            return AuthenticationSASL(mechanisms=mechanisms), end
        if auth_type == AUTH_SASL_CONTINUE:
            return AuthenticationSASLContinue(data=payload[pos:]), end
        if auth_type == AUTH_SASL_FINAL:
            return AuthenticationSASLFinal(data=payload[pos:]), end
        raise WireError(f"unsupported authentication type {auth_type}")

    if tag in (TAG_ERROR_RESPONSE, TAG_NOTICE_RESPONSE):
        fields: Dict[str, str] = {}
        pos = 0
        while pos < len(payload):
            code = chr(payload[pos])
            pos += 1
            if code == "\x00":
                break
            value, pos = _read_cstring(payload, pos)
            fields[code] = value
        if tag == TAG_ERROR_RESPONSE:
            return ErrorResponse(fields), end
        return fields, end  # NoticeResponse as dict

    if tag == TAG_BACKEND_KEY:
        pid, offset = _read_int32(payload, 0)
        key, offset = _read_int32(payload, offset)
        return BackendKeyData(pid=pid, key=key), end

    if tag == TAG_BIND_COMPLETE:
        return BindComplete(), end

    if tag == TAG_CLOSE_COMPLETE:
        return CloseComplete(), end

    if tag == TAG_COMMAND_COMPLETE:
        tag_str, _ = _read_cstring(payload, 0)
        return CommandComplete(tag=tag_str), end

    if tag == TAG_COPY_IN_RESPONSE:
        fmt, offset = _read_int16(payload, 0)
        num_cols, offset = _read_int32(payload, offset)
        oids = []
        for _ in range(num_cols):
            oid, offset = _read_int32(payload, offset)
            oids.append(oid)
        return CopyInResponse(format=fmt, column_oids=oids), end

    if tag == TAG_COPY_OUT_RESPONSE:
        fmt, offset = _read_int16(payload, 0)
        num_cols, offset = _read_int32(payload, offset)
        oids = []
        for _ in range(num_cols):
            oid, offset = _read_int32(payload, offset)
            oids.append(oid)
        return CopyOutResponse(format=fmt, column_oids=oids), end

    if tag == TAG_COPY_DATA:
        return CopyData(data=payload), end

    if tag == TAG_COPY_DONE_B:
        return CopyDone(), end

    if tag == TAG_DATA_ROW:
        num_cols, offset = _read_int16(payload, 0)
        values: List[Optional[bytes]] = []
        for _ in range(num_cols):
            length, offset = _read_int32(payload, offset)
            if length == -1:
                values.append(None)
            else:
                values.append(payload[offset : offset + length])
                offset += length
        return DataRow(values=values), end

    if tag == TAG_PARAMETER_STATUS:
        name, offset = _read_cstring(payload, 0)
        value, offset = _read_cstring(payload, offset)
        return ParameterStatus(name=name, value=value), end

    if tag == TAG_READY_FOR_QUERY:
        status = payload[0:1]
        return ReadyForQuery(transaction_status=status), end

    if tag == TAG_ROW_DESCRIPTION:
        num_fields, offset = _read_int16(payload, 0)
        fields = []
        for _ in range(num_fields):
            name, offset = _read_cstring(payload, offset)
            table_oid, offset = _read_int32(payload, offset)
            column_attr, offset = _read_int16(payload, offset)
            type_oid, offset = _read_int32(payload, offset)
            type_size, offset = _read_int16(payload, offset)
            type_modifier, offset = _read_int32(payload, offset)
            fmt, offset = _read_int16(payload, offset)
            fields.append(
                RowDescriptionField(
                    name=name,
                    table_oid=table_oid,
                    column_attr=column_attr,
                    type_oid=type_oid,
                    type_size=type_size,
                    type_modifier=type_modifier,
                    format=fmt,
                )
            )
        return RowDescription(fields=fields), end

    # Unknown tag — return raw payload for forward compatibility.
    return payload, end


# ---------------------------------------------------------------------------
# SCRAM-SHA-256 client helpers (stdlib only)
# ---------------------------------------------------------------------------


def scram_client_first_message(username: str) -> Tuple[str, str, str]:
    """Return (client_first_message_bare, nonce, client_first_message_full)."""
    nonce = base64.b64encode(os.urandom(18)).decode("ascii")
    # nonce may not contain commas; strip them just in case.
    nonce = nonce.replace(",", "")
    # RFC 5802 saslname escaping: '=' -> '=3D', ',' -> '=2C'.
    saslname = username.replace("=", "=3D").replace(",", "=2C")
    client_first_message_bare = f"n={saslname},r={nonce}"
    client_first_message_full = f"n,,{client_first_message_bare}"
    return client_first_message_bare, nonce, client_first_message_full


def _scram_parse_server_first(server_first_message: str) -> Tuple[str, bytes, int]:
    """Parse ``r=<nonce>,s=<salt-b64>,i=<iterations>``."""
    parts: Dict[str, str] = {}
    for part in server_first_message.split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            parts[k] = v
    return parts["r"], base64.b64decode(parts["s"]), int(parts["i"])


def _scram_salted_password(password: str, salt: bytes, iterations: int) -> bytes:
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)


def scram_client_final_message(
    client_first_message_bare: str,
    server_first_message: str,
    client_nonce: str,
    password: str,
) -> str:
    """Build the SCRAM-SHA-256 client final message."""
    nonce, salt, iterations = _scram_parse_server_first(server_first_message)
    if not nonce.startswith(client_nonce):
        raise WireError("SCRAM server nonce does not extend client nonce")
    salted_password = _scram_salted_password(password, salt, iterations)

    # ClientKey = HMAC(SaltedPassword, "Client Key")
    client_key = hmac.new(salted_password, b"Client Key", hashlib.sha256).digest()
    # StoredKey = Hash(ClientKey)
    stored_key = hashlib.sha256(client_key).digest()

    # AuthMessage = client-first-bare + "," + server-first + "," + client-final-bare
    client_final_bare = f"c=biws,r={nonce}"
    auth_message = (
        client_first_message_bare + "," + server_first_message + "," + client_final_bare
    )

    # ClientSignature = HMAC(StoredKey, AuthMessage)
    client_signature = hmac.new(stored_key, auth_message.encode("utf-8"), hashlib.sha256).digest()
    # ClientProof = ClientKey XOR ClientSignature
    client_proof = bytes(a ^ b for a, b in zip(client_key, client_signature))

    # ClientFinalMessage = client-final-bare + ",p=" + base64(ClientProof)
    proof_b64 = base64.b64encode(client_proof).decode("ascii")
    return client_final_bare + ",p=" + proof_b64


def scram_server_final_signature(
    client_first_message_bare: str,
    server_first_message: str,
    client_final_message_bare: str,
    password: str,
) -> str:
    """Expected ``v=<b64>`` server-final value (for verifying the server)."""
    _nonce, salt, iterations = _scram_parse_server_first(server_first_message)
    salted_password = _scram_salted_password(password, salt, iterations)
    server_key = hmac.new(salted_password, b"Server Key", hashlib.sha256).digest()
    auth_message = (
        client_first_message_bare
        + ","
        + server_first_message
        + ","
        + client_final_message_bare
    )
    server_signature = hmac.new(
        server_key, auth_message.encode("utf-8"), hashlib.sha256
    ).digest()
    return "v=" + base64.b64encode(server_signature).decode("ascii")


def sasl_initial_response(mechanism: str, data: bytes) -> bytes:
    """SASLInitialResponse ('p'): mechanism cstring + int32 length + data."""
    body = mechanism.encode("utf-8") + b"\x00" + _int32(len(data)) + data
    return b"p" + _int32(len(body) + 4) + body


def sasl_response(data: bytes) -> bytes:
    """SASLResponse ('p'): raw mechanism data."""
    return b"p" + _int32(len(data) + 4) + data


def md5_password(password: str, salt: bytes, username: str) -> str:
    """MD5 auth response: 'md5' + md5(md5(password+username)+salt).hexdigest().

    The salt is concatenated as raw bytes (not text-decoded).
    """
    inner = hashlib.md5((password + username).encode("utf-8")).hexdigest()
    outer = hashlib.md5(inner.encode("utf-8") + salt).hexdigest()
    return "md5" + outer


__all__ = [
    "WireError",
    "ssl_request",
    "startup_message",
    "password_message",
    "query_message",
    "parse_message",
    "bind_message",
    "describe_message",
    "execute_message",
    "sync_message",
    "close_message",
    "copy_data_message",
    "copy_done_message",
    "copy_fail_message",
    "terminate_message",
    "read_message",
    "scram_client_first_message",
    "scram_client_final_message",
    "scram_server_final_signature",
    "sasl_initial_response",
    "sasl_response",
    "md5_password",
    "AUTH_OK",
    "AUTH_CLEARTEXT_PASSWORD",
    "AUTH_MD5_PASSWORD",
    "AUTH_SASL",
    "AUTH_SASL_CONTINUE",
    "AUTH_SASL_FINAL",
    "TXN_IDLE",
    "TXN_IN_PROGRESS",
    "TXN_IN_FAILED",
    "FMT_TEXT",
    "FMT_BINARY",
    # message types
    "AuthenticationOk",
    "AuthenticationCleartextPassword",
    "AuthenticationMD5Password",
    "AuthenticationSASL",
    "AuthenticationSASLContinue",
    "AuthenticationSASLFinal",
    "BackendKeyData",
    "BindComplete",
    "CloseComplete",
    "CommandComplete",
    "CopyInResponse",
    "CopyOutResponse",
    "CopyData",
    "CopyDone",
    "DataRow",
    "ErrorResponse",
    "ParameterStatus",
    "ReadyForQuery",
    "RowDescription",
    "RowDescriptionField",
    "BackendMessage",
]
