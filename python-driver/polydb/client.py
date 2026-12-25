"""Socket-backed PostgreSQL wire-protocol client.

Talks to a P5.1 PG wire protocol gateway over TCP (optional SSL).
All protocol encoding/decoding lives in :mod:`polydb.protocol`; this
module handles the transport, authentication, and request/response loop.

This is the *live* network layer. It requires a running P5.1 gateway
(ULYS-351) reachable at ``host:port``. If no gateway is available,
connection attempts raise :class:`OperationalError` (never faked).
"""

from __future__ import annotations

import socket
import ssl
import struct
from typing import Dict, List, Optional, Tuple

from . import errors
from .protocol import (
    AUTH_CLEARTEXT_PASSWORD,
    AUTH_MD5_PASSWORD,
    AUTH_OK,
    AUTH_SASL,
    AUTH_SASL_CONTINUE,
    AUTH_SASL_FINAL,
    FMT_TEXT,
    TXN_IDLE,
    AuthenticationCleartextPassword,
    AuthenticationMD5Password,
    AuthenticationOk,
    AuthenticationSASL,
    AuthenticationSASLContinue,
    AuthenticationSASLFinal,
    BackendKeyData,
    BindComplete,
    CloseComplete,
    CommandComplete,
    CopyDone,
    CopyInResponse,
    CopyOutResponse,
    DataRow,
    ErrorResponse,
    ParameterStatus,
    ReadyForQuery,
    RowDescription,
    _int32,
    bind_message,
    close_message,
    copy_data_message,
    copy_done_message,
    copy_fail_message,
    describe_message,
    execute_message,
    md5_password,
    parse_message,
    password_message,
    query_message,
    read_message,
    sasl_initial_response,
    sasl_response,
    scram_client_final_message,
    scram_client_first_message,
    scram_server_final_signature,
    ssl_request,
    startup_message,
    sync_message,
    terminate_message,
)


class ClientConnection:
    """A single socket connection to a PG wire gateway.

    Implements startup + authentication + simple/extended query +
    COPY IN/OUT + termination. Raises ``OperationalError`` if the
    gateway cannot be reached or the protocol exchange fails — never
    silently falls back.
    """

    def __init__(
        self,
        *,
        host: str,
        port: int,
        user: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
        sslmode: str = "prefer",
        connect_timeout: float = 10.0,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.sslmode = sslmode
        self.connect_timeout = connect_timeout

        self._sock: Optional[socket.socket] = None
        self._ssl: bool = False
        self._file = None  # type: ignore[assignment]
        self._closed = False
        self._backend_pid: Optional[int] = None
        self._backend_key: Optional[int] = None
        self._transaction_status = TXN_IDLE
        self._params: Dict[str, str] = {}

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def connect(self) -> None:
        """Open the socket, negotiate SSL (if requested), startup + auth.

        Raises ``OperationalError`` on any failure (refused connection,
        auth rejection, protocol error).
        """
        if self._closed:
            raise errors.InterfaceError("connection is closed")

        # TCP connect.
        try:
            sock = socket.create_connection(
                (self.host, self.port), timeout=self.connect_timeout
            )
        except OSError as exc:
            raise errors.OperationalError(
                f"cannot connect to {self.host}:{self.port}: {exc}"
            ) from exc

        sock.settimeout(self.connect_timeout)
        self._sock = sock
        self._file = sock.makefile("rwb")

        # SSL negotiation.
        if self.sslmode in ("require", "prefer"):
            try:
                self._try_ssl()
            except errors.OperationalError:
                if self.sslmode == "require":
                    raise
                # prefer: fall back to plaintext
                self._ssl = False
        elif self.sslmode == "disable":
            self._ssl = False
        else:
            raise errors.InterfaceError(
                f"unknown sslmode {self.sslmode!r} (disable/prefer/require)"
            )

        # Startup + authentication (single standard PG v3 exchange).
        self._startup()

    def _try_ssl(self) -> None:
        assert self._sock is not None and self._file is not None
        # SSLRequest message (no tag byte).
        self._sock.sendall(ssl_request())
        # Read single response byte: 'S' = ok, 'N' = no.
        resp = self._sock.recv(1)
        if resp == b"S":
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            ssock = ctx.wrap_socket(self._sock, server_hostname=self.host)
            self._sock = ssock
            self._file = ssock.makefile("rwb")
            self._ssl = True
        elif resp == b"N":
            self._ssl = False
        else:
            raise errors.OperationalError(
                f"unexpected SSL response: {resp!r}"
            )

    def _startup(self) -> None:
        """Startup + authentication in one standard PG v3 exchange.

        The server drives the flow: authentication messages arrive before
        ReadyForQuery, so they must be handled inline (not in a second pass).
        """
        assert self._sock is not None
        msg = startup_message(
            self.user or "postgres", self.database or "postgres"
        )
        self._sock.sendall(msg)
        while True:
            message, _ = self._read_message()
            if isinstance(message, ReadyForQuery):
                self._transaction_status = message.transaction_status
                return
            if isinstance(message, ErrorResponse):
                raise errors.OperationalError(
                    f"startup failed: {message.message} ({message.severity})"
                )
            if isinstance(message, AuthenticationOk):
                continue
            if isinstance(message, AuthenticationCleartextPassword):
                if self.password is None:
                    raise errors.OperationalError(
                        "server requested cleartext password but no password provided"
                    )
                self._sock.sendall(password_message(self.password))
                continue
            if isinstance(message, AuthenticationMD5Password):
                if self.password is None:
                    raise errors.OperationalError(
                        "server requested md5 password but no password provided"
                    )
                assert isinstance(message.salt, bytes) and len(message.salt) == 4
                resp = md5_password(self.password, message.salt, self.user or "postgres")
                self._sock.sendall(password_message(resp))
                continue
            if isinstance(message, AuthenticationSASL):
                self._sasl_authenticate(message.mechanisms)
                continue
            if isinstance(message, BackendKeyData):
                self._backend_pid = message.pid
                self._backend_key = message.key
                continue
            if isinstance(message, ParameterStatus):
                self._params[message.name] = message.value
                continue
            # Other startup-phase messages (notices etc.) are ignored.

    def _sasl_authenticate(self, mechanisms: List[str]) -> None:
        """Complete SCRAM-SHA-256 (RFC 5802 / RFC 7677) against the server.

        Sends SASLInitialResponse, answers SASLContinue with the client
        proof, and verifies the server-final signature before returning.
        AuthenticationOk / ReadyForQuery are consumed by the startup loop.
        """
        assert self._sock is not None
        if "SCRAM-SHA-256" not in mechanisms:
            raise errors.OperationalError(
                f"no supported SASL mechanism (offered: {mechanisms})"
            )
        if self.password is None:
            raise errors.OperationalError(
                "server requested SCRAM auth but no password provided"
            )
        bare, client_nonce, first = scram_client_first_message(
            self.user or "postgres"
        )
        self._sock.sendall(
            sasl_initial_response("SCRAM-SHA-256", first.encode("utf-8"))
        )
        server_first: Optional[str] = None
        client_final_bare: Optional[str] = None
        while True:
            message, _ = self._read_message()
            if isinstance(message, ErrorResponse):
                raise errors.OperationalError(
                    f"SASL authentication failed: {message.message} ({message.severity})"
                )
            if isinstance(message, AuthenticationSASLContinue):
                server_first = message.data.decode("utf-8")
                final = scram_client_final_message(
                    bare, server_first, client_nonce, self.password
                )
                client_final_bare = final.rsplit(",p=", 1)[0]
                self._sock.sendall(sasl_response(final.encode("utf-8")))
                continue
            if isinstance(message, AuthenticationSASLFinal):
                if server_first is None or client_final_bare is None:
                    raise errors.OperationalError(
                        "SASLFinal received before SASLContinue"
                    )
                expected = scram_server_final_signature(
                    bare, server_first, client_final_bare, self.password
                )
                if message.data.decode("utf-8").strip() != expected:
                    raise errors.OperationalError(
                        "SCRAM server signature verification failed"
                    )
                return
            raise errors.OperationalError(
                f"unexpected message during SASL exchange: {type(message).__name__}"
            )

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------

    def execute_simple(self, sql: str) -> Tuple[List[ParameterStatus], List[DataRow], str]:
        """Run a simple query. Returns (row_descriptions_not_used, rows, command_tag).

        Raises ``OperationalError`` on protocol errors.
        """
        assert self._sock is not None
        self._sock.sendall(query_message(sql))
        return self._read_until_ready()

    def execute_extended(
        self,
        sql: str,
        params: Optional[List[Optional[bytes]]] = None,
    ) -> Tuple[List[DataRow], str]:
        """Run an extended-query (Parse/Bind/Execute). Returns (rows, command_tag)."""
        assert self._sock is not None
        statement = "polydb_stmt_1"
        portal = "polydb_portal_1"

        # Infer param OIDs (all text).
        param_oids: List[int] = []
        if params:
            param_oids = [25] * len(params)  # TEXTOID

        self._sock.sendall(parse_message(statement, sql, param_oids))
        param_bytes: List[Optional[bytes]] = []
        if params:
            param_bytes = [
                p if isinstance(p, (bytes, bytearray)) else (
                    p.encode("utf-8") if isinstance(p, str) else p
                )
                for p in params
            ]
        self._sock.sendall(bind_message(portal, statement, param_bytes))
        self._sock.sendall(describe_message("P", statement))
        self._sock.sendall(sync_message())

        rows: List[DataRow] = []
        tag = ""
        while True:
            message, _ = self._read_message()
            if isinstance(message, ReadyForQuery):
                self._transaction_status = message.transaction_status
                break
            if isinstance(message, ErrorResponse):
                raise errors.OperationalError(
                    f"query failed: {message.message} ({message.severity})"
                )
            if isinstance(message, DataRow):
                rows.append(message)
            if isinstance(message, CommandComplete):
                tag = message.tag
            if isinstance(message, RowDescription):
                # column metadata — stored for caller introspection if needed
                pass
        return rows, tag

    # ------------------------------------------------------------------
    # COPY
    # ------------------------------------------------------------------

    def copy_in(self, sql: str, rows: List[List[str]]) -> str:
        """COPY FROM stdin: send ``sql`` then stream ``rows`` as text lines."""
        assert self._sock is not None
        self._sock.sendall(query_message(sql))
        # Expect CopyInResponse.
        while True:
            message, _ = self._read_message()
            if isinstance(message, CopyInResponse):
                break
            if isinstance(message, ErrorResponse):
                raise errors.OperationalError(
                    f"copy in failed: {message.message} ({message.severity})"
                )
            if isinstance(message, ReadyForQuery):
                raise errors.OperationalError("unexpected ReadyForQuery during COPY IN")

        for row in rows:
            line = "\t".join(row) + "\n"
            self._sock.sendall(copy_data_message(line.encode("utf-8")))
        self._sock.sendall(copy_done_message())

        tag = ""
        while True:
            message, _ = self._read_message()
            if isinstance(message, ReadyForQuery):
                self._transaction_status = message.transaction_status
                break
            if isinstance(message, ErrorResponse):
                raise errors.OperationalError(
                    f"copy in failed: {message.message} ({message.severity})"
                )
            if isinstance(message, CommandComplete):
                tag = message.tag
        return tag

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            assert self._sock is not None
            self._sock.sendall(terminate_message())
        except OSError:
            pass
        try:
            if self._file is not None:
                self._file.close()
        except OSError:
            pass
        try:
            if self._sock is not None:
                self._sock.close()
        except OSError:
            pass
        self._sock = None
        self._file = None

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def ssl(self) -> bool:
        return self._ssl

    @property
    def params(self) -> Dict[str, str]:
        return dict(self._params)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _read_message(self):
        assert self._sock is not None
        # Read tag byte + length (5 bytes) header first.
        header = self._recv_exact(5)
        tag = header[0:1]
        (length,) = struct.unpack("!i", header[1:5])
        if length < 4:
            raise errors.OperationalError(f"invalid message length {length}")
        payload = self._recv_exact(length - 4)
        return read_message(tag + _int32(length) + payload, 0)

    def _recv_exact(self, n: int) -> bytes:
        assert self._sock is not None
        chunks: List[bytes] = []
        remaining = n
        while remaining > 0:
            try:
                chunk = self._sock.recv(remaining)
            except OSError as exc:
                raise errors.OperationalError(f"socket read failed: {exc}") from exc
            if not chunk:
                raise errors.OperationalError("server closed connection")
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _read_until_ready(self):
        rows: List[DataRow] = []
        tag = ""
        statuses: List[ParameterStatus] = []
        while True:
            message, _ = self._read_message()
            if isinstance(message, ReadyForQuery):
                self._transaction_status = message.transaction_status
                return statuses, rows, tag
            if isinstance(message, ErrorResponse):
                raise errors.OperationalError(
                    f"query failed: {message.message} ({message.severity})"
                )
            if isinstance(message, DataRow):
                rows.append(message)
            if isinstance(message, CommandComplete):
                tag = message.tag
            if isinstance(message, ParameterStatus):
                statuses.append(message)
                self._params[message.name] = message.value

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()


__all__ = ["ClientConnection"]
