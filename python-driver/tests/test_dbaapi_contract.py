"""Offline DB-API 2.0 contract tests for the polydb driver design.

These tests verify the *interface design* only:
  * PEP 249 exception hierarchy
  * Module-level attributes (apilevel, threadsafety, paramstyle)
  * Public API surface (connect, connect_async, create_pool, ...)
  * Connection / Cursor / AsyncCursor / Pool signatures
  * PostgreSQL <-> Python type mapping (pure, offline)
  * connect / connect_async / create_pool raise NotImplementedError
      — no live gateway is ever contacted, so no integration is faked.
  * Pool argument validation
  * Mock-gateway contract: the driver formats parameters correctly
      against a fake gateway object (offline, in-process).

Run with:  python3 -m unittest python-driver.tests.test_dbaapi_contract
           (or from the repo root:  python3 -m unittest discover -s python-driver/tests)
"""

from __future__ import annotations

import asyncio
import json
import unittest
from unittest import mock

from polydb import (
    OperationalError,
    apilevel,
    connect,
    connect_async,
    create_pool,
    threadsafety,
    paramstyle,
)
from polydb import errors
from polydb.connection import Connection, AsyncConnection
from polydb.cursor import Cursor, AsyncCursor
from polydb.pool import Pool
from polydb.types import pg_type_to_python, pg_convert, python_to_pg_type


def _closed_port() -> int:
    """A TCP port guaranteed to have no listener (bind :0, record, close).

    Tests that assert "gateway unavailable" must not assume 5432 is free:
    a real PostgreSQL (or another gateway) may be running on this machine.
    """
    import socket

    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    finally:
        s.close()


class TestPep249ModuleAttributes(unittest.TestCase):
    def test_apilevel(self):
        self.assertEqual(apilevel, "2.0")

    def test_threadsafety(self):
        # 1 = threads may share the module, not connections.
        self.assertEqual(threadsafety, 1)

    def test_paramstyle(self):
        self.assertEqual(paramstyle, "pyformat")


class TestPep249ExceptionHierarchy(unittest.TestCase):
    def test_standard_tree(self):
        # Warning is not a subclass of Error.
        self.assertNotIn(errors.Error, errors.Warning.__mro__)

        # Error tree.
        self.assertTrue(issubclass(errors.InterfaceError, errors.Error))
        self.assertTrue(issubclass(errors.DatabaseError, errors.Error))
        self.assertTrue(issubclass(errors.DataError, errors.DatabaseError))
        self.assertTrue(issubclass(errors.OperationalError, errors.DatabaseError))
        self.assertTrue(issubclass(errors.IntegrityError, errors.DatabaseError))
        self.assertTrue(issubclass(errors.InternalError, errors.DatabaseError))
        self.assertTrue(issubclass(errors.ProgrammingError, errors.DatabaseError))
        self.assertTrue(issubclass(errors.NotSupportedError, errors.DatabaseError))

    def test_exception_instantiation(self):
        for exc in (
            errors.Warning,
            errors.Error,
            errors.InterfaceError,
            errors.DatabaseError,
            errors.DataError,
            errors.OperationalError,
            errors.IntegrityError,
            errors.InternalError,
            errors.ProgrammingError,
            errors.NotSupportedError,
        ):
            instance = exc("boom")
            self.assertIsInstance(instance, Exception)
            self.assertEqual(str(instance), "boom")

    def test_exceptions_reexported_at_package_level(self):
        import polydb

        for name in (
            "Warning", "Error", "InterfaceError", "DatabaseError",
            "DataError", "OperationalError", "IntegrityError",
            "InternalError", "ProgrammingError", "NotSupportedError",
        ):
            self.assertTrue(hasattr(polydb, name))


class TestPublicApiSurface(unittest.TestCase):
    def test_connect_raises_operational_error_without_gateway(self):
        # P5.1 is not available: connect must fail honestly, not fake success.
        with self.assertRaises(OperationalError):
            connect(host="127.0.0.1", port=_closed_port(), user="u", password="***",
                    database="d", connect_timeout=1)

    def test_connect_async_raises_operational_error_without_gateway(self):
        conn = connect_async(host="127.0.0.1", port=_closed_port(), user="u",
                             password="p", database="d", connect_timeout=1)
        self.assertIsInstance(conn, AsyncConnection)
        loop = asyncio.new_event_loop()
        try:
            with self.assertRaises(OperationalError):
                loop.run_until_complete(conn.execute("SELECT 1"))
        finally:
            loop.close()

    def test_create_pool_raises_operational_error_without_gateway(self):
        pool = create_pool(min_size=1, max_size=5, host="127.0.0.1",
                           port=_closed_port(), user="u", password="***",
                           database="d", connect_timeout=1)
        self.assertIsInstance(pool, Pool)
        loop = asyncio.new_event_loop()
        try:
            with self.assertRaises(OperationalError):
                loop.run_until_complete(pool.acquire())
        finally:
            loop.close()

    def test_required_callables_exist(self):
        import polydb
        for name in ("connect", "connect_async", "create_pool"):
            self.assertTrue(callable(getattr(polydb, name)))


class TestConnectionContract(unittest.TestCase):
    def test_connection_attributes(self):
        conn = Connection(
            host="localhost", port=5432, user="u", password="p",
            database="d", sslmode="prefer", connect_timeout=30,
        )
        self.assertEqual(conn.host, "localhost")
        self.assertEqual(conn.port, 5432)
        self.assertEqual(conn.user, "u")
        self.assertEqual(conn.database, "d")
        self.assertFalse(conn.closed)
        self.assertFalse(conn.autocommit)

    def test_connection_autocommit_toggle(self):
        conn = Connection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        conn.autocommit = True
        self.assertTrue(conn.autocommit)

    def test_connection_cursor_returns_cursor(self):
        conn = Connection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        cur = conn.cursor()
        self.assertIsInstance(cur, Cursor)
        self.assertIs(cur.connection, conn)

    def test_connection_commit_rollback_close(self):
        conn = Connection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        # commit/rollback attempt a real connection; without P5.1 they fail
        # with OperationalError, not NotImplementedError.
        with self.assertRaises(OperationalError):
            conn.commit()
        with self.assertRaises(OperationalError):
            conn.rollback()
        conn.close()
        self.assertTrue(conn.closed)

    def test_connection_copy_from_to(self):
        conn = Connection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        # copy_from delegates to the client; without a gateway it raises
        # OperationalError. copy_to is not yet a pull API.
        with self.assertRaises(OperationalError):
            conn.copy_from("t", ["a"], [])
        with self.assertRaises(errors.NotSupportedError):
            conn.copy_to("t", ["a"], [])

    def test_closed_connection_operations_raise_interface_error(self):
        conn = Connection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        conn.close()
        with self.assertRaises(errors.InterfaceError):
            conn.cursor()


class TestAsyncConnectionContract(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(None)

    def tearDown(self):
        self.loop.close()

    def _run(self, coro):
        return self.loop.run_until_complete(coro)

    def test_async_connection_context_manager(self):
        conn = AsyncConnection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        self.assertFalse(conn.closed)
        self._run(conn.close())
        self.assertTrue(conn.closed)

    def test_async_execute_raises(self):
        conn = AsyncConnection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        with self.assertRaises(OperationalError):
            self._run(conn.execute("SELECT 1"))


class TestCursorContract(unittest.TestCase):
    def setUp(self):
        self.conn = Connection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        self.cur = self.conn.cursor()

    def test_cursor_initial_state(self):
        self.assertIsNone(self.cur.description)
        self.assertEqual(self.cur.rowcount, -1)
        self.assertEqual(self.cur.rownumber, 0)
        self.assertFalse(self.cur.closed)

    def test_cursor_execute_raises(self):
        with self.assertRaises(OperationalError):
            self.cur.execute("SELECT 1")

    def test_cursor_fetch_without_execute(self):
        # No rows have been fetched yet; fetchers return empty.
        self.assertIsNone(self.cur.fetchone())
        self.assertEqual(self.cur.fetchall(), [])
        self.assertEqual(self.cur.fetchmany(5), [])

    def test_cursor_close(self):
        self.cur.close()
        self.assertTrue(self.cur.closed)

    def test_closed_cursor_raises(self):
        self.cur.close()
        with self.assertRaises(errors.InterfaceError):
            self.cur.execute("SELECT 1")

    def test_cursor_copy_from_to(self):
        # copy_from delegates to the connection; without a gateway it raises
        # OperationalError. copy_to is not yet a pull API.
        with self.assertRaises(OperationalError):
            self.cur.copy_from("t", ["a"], [])
        with self.assertRaises(errors.NotSupportedError):
            self.cur.copy_to("t", ["a"], [])


class TestTypeMappingContract(unittest.TestCase):
    def test_known_oids_map_to_python_types(self):
        self.assertIs(pg_type_to_python(23), int)      # INT4
        self.assertIs(pg_type_to_python(20), int)      # INT8
        self.assertIs(pg_type_to_python(700), float)   # FLOAT4
        self.assertIs(pg_type_to_python(701), float)   # FLOAT8
        self.assertIs(pg_type_to_python(25), str)      # TEXT
        self.assertIs(pg_type_to_python(16), bool)     # BOOL
        self.assertIs(pg_type_to_python(1700), __import__("decimal").Decimal)  # NUMERIC
        self.assertIs(pg_type_to_python(2950), __import__("uuid").UUID)        # UUID

    def test_unknown_oid_returns_none(self):
        self.assertIsNone(pg_type_to_python(999999))

    def test_python_to_pg_type(self):
        self.assertEqual(python_to_pg_type(int), 20)   # INT8 chosen for int
        self.assertEqual(python_to_pg_type(str), 25)   # TEXT
        self.assertEqual(python_to_pg_type(bool), 16)  # BOOL
        self.assertIsNone(python_to_pg_type(object))

    def test_pg_convert_round_trip_known(self):
        self.assertEqual(pg_convert(23, "42"), 42)
        self.assertEqual(pg_convert(701, "3.14"), 3.14)
        self.assertEqual(pg_convert(25, "hello"), "hello")

    def test_pg_convert_unknown_oid_passthrough(self):
        self.assertEqual(pg_convert(999999, "whatever"), "whatever")


class TestPoolContract(unittest.TestCase):
    def _pool_kwargs(self):
        return dict(
            host="h", port=5, user="u", password="p",
            database="d", sslmode="prefer",
        )

    def test_pool_validation(self):
        with self.assertRaises(ValueError):
            Pool(min_size=5, max_size=1, **self._pool_kwargs())
        with self.assertRaises(ValueError):
            Pool(min_size=0, max_size=0, **self._pool_kwargs())

    def test_pool_attributes(self):
        pool = Pool(
            min_size=2, max_size=10, host="h", port=5,
            user="u", password="p", database="d", sslmode="prefer",
        )
        self.assertEqual(pool.min_size, 2)
        self.assertEqual(pool.max_size, 10)
        self.assertFalse(pool.closed)

    def test_pool_acquire_raises(self):
        pool = Pool(
            min_size=1, max_size=5, host="h", port=5,
            user="u", password="p", database="d", sslmode="prefer",
        )
        loop = asyncio.new_event_loop()
        try:
            with self.assertRaises(OperationalError):
                loop.run_until_complete(pool.acquire())
        finally:
            loop.close()


class TestScramKnownAnswer(unittest.TestCase):
    """RFC 7677 §3 test vector for SCRAM-SHA-256."""

    def test_rfc7677_client_final(self):
        from polydb.protocol import (
            scram_client_final_message,
            scram_server_final_signature,
        )

        client_first_bare = "n=user,r=rOprNGfwEbeRWgbNEkqO"
        server_first = (
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
            "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
        )
        server_nonce = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
        final = scram_client_final_message(
            client_first_bare, server_first, "rOprNGfwEbeRWgbNEkqO", "pencil"
        )
        self.assertEqual(
            final,
            "c=biws,r=" + server_nonce + ","
            "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
        )
        # The server-final signature must match the RFC's v= value too.
        sig = scram_server_final_signature(
            client_first_bare, server_first, "c=biws,r=" + server_nonce, "pencil"
        )
        self.assertEqual(sig, "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")

    def test_nonce_mismatch_rejected(self):
        from polydb.protocol import WireError, scram_client_final_message

        with self.assertRaises(WireError):
            scram_client_final_message(
                "n=user,r=CLIENTNONCE",
                "r=OTHERNONCE,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
                "CLIENTNONCE",
                "pencil",
            )

    def test_saslname_escaping(self):
        from polydb.protocol import scram_client_first_message

        bare, _nonce, full = scram_client_first_message("a=b,c")
        self.assertTrue(bare.startswith("n=a=3Db=2Cc,r="))
        self.assertTrue(full.startswith("n,,"))


class TestMd5KnownAnswer(unittest.TestCase):
    def test_raw_byte_salt(self):
        import hashlib

        from polydb.protocol import md5_password

        # Salt with bytes > 0x7F: the response must hash the RAW salt bytes,
        # not a latin-1/utf-8 round-trip of them.
        salt = b"\xff\xfe\x00\x80"
        inner = hashlib.md5(b"pwuser").hexdigest()
        expected = "md5" + hashlib.md5(inner.encode("utf-8") + salt).hexdigest()
        self.assertEqual(md5_password("pw", salt, "user"), expected)


class TestFrontendFraming(unittest.TestCase):
    """Frontend messages must be tag + int32(len+4) + body (PG v3 wire)."""

    def test_known_frames(self):
        import struct

        from polydb.protocol import (
            execute_message,
            parse_message,
            password_message,
            query_message,
            sync_message,
            terminate_message,
        )

        def frame(tag: bytes, body: bytes) -> bytes:
            return tag + struct.pack("!i", len(body) + 4) + body

        self.assertEqual(password_message("pw"), frame(b"p", b"pw\x00"))
        self.assertEqual(query_message("SELECT 1"), frame(b"Q", b"SELECT 1\x00"))
        self.assertEqual(sync_message(), b"S\x00\x00\x00\x04")
        self.assertEqual(terminate_message(), b"X\x00\x00\x00\x04")
        self.assertEqual(
            parse_message("", "SELECT 1"),
            frame(b"P", b"\x00SELECT 1\x00" + struct.pack("!h", 0)),
        )
        self.assertEqual(
            execute_message("", 0),
            frame(b"E", b"\x00" + struct.pack("!i", 0)),
        )


class _FakeGateway:
    """In-process PG wire server for auth handshake tests (stdlib only).

    Speaks just enough of the v3 protocol to drive the client through
    startup + trust/cleartext/md5/SCRAM authentication. The SCRAM server
    side is implemented independently of the driver's client helpers.
    """

    def __init__(self, mode: str, password: str = "s3cret", user: str = "u"):
        import socket
        import threading

        self.mode = mode
        self.password = password
        self.user = user
        self.error = None
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.port = self.listener.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    # -- framing helpers ------------------------------------------------
    @staticmethod
    def _msg(tag: bytes, payload: bytes) -> bytes:
        import struct

        return tag + struct.pack("!i", len(payload) + 4) + payload

    def _auth(self, auth_type: int, extra: bytes = b"") -> bytes:
        import struct

        return self._msg(b"R", struct.pack("!i", auth_type) + extra)

    def _rfq(self) -> bytes:
        return self._msg(b"Z", b"I")

    def _error(self, message: str) -> bytes:
        payload = (
            b"SERROR\x00VERROR\x00C28P01\x00M"
            + message.encode("utf-8")
            + b"\x00\x00"
        )
        return self._msg(b"E", payload)

    @staticmethod
    def _recv_exact(sock, n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("client closed mid-message")
            buf += chunk
        return buf

    def _read_startup(self, sock):
        import struct

        while True:
            (length,) = struct.unpack("!i", self._recv_exact(sock, 4))
            body = self._recv_exact(sock, length - 4)
            (code,) = struct.unpack("!i", body[:4])
            if code == 80877103:  # SSLRequest
                sock.sendall(b"N")
                continue
            assert code == 196608, "expected protocol v3.0"
            return body

    def _read_tagged(self, sock):
        import struct

        tag = self._recv_exact(sock, 1)
        (length,) = struct.unpack("!i", self._recv_exact(sock, 4))
        return tag, self._recv_exact(sock, length - 4)

    # -- auth flows -----------------------------------------------------
    def _handle(self, sock):
        import base64
        import hashlib
        import hmac
        import struct

        self._read_startup(sock)
        if self.mode == "trust":
            sock.sendall(self._auth(0) + self._rfq())
        elif self.mode == "cleartext":
            sock.sendall(self._auth(3))
            tag, payload = self._read_tagged(sock)
            assert tag == b"p"
            assert payload == self.password.encode("utf-8") + b"\x00"
            sock.sendall(self._auth(0) + self._rfq())
        elif self.mode == "md5":
            salt = b"\xde\xad\xbe\xef"
            sock.sendall(self._auth(5, salt))
            tag, payload = self._read_tagged(sock)
            assert tag == b"p"
            inner = hashlib.md5(
                (self.password + self.user).encode("utf-8")
            ).hexdigest()
            expected = (
                "md5" + hashlib.md5(inner.encode("utf-8") + salt).hexdigest()
            )
            assert payload == expected.encode("utf-8") + b"\x00", "bad md5 response"
            sock.sendall(self._auth(0) + self._rfq())
        elif self.mode in ("scram", "scram_bad_password", "scram_tampered_final"):
            sock.sendall(self._auth(10, b"SCRAM-SHA-256\x00\x00"))
            tag, payload = self._read_tagged(sock)
            assert tag == b"p"
            mech, _, rest = payload.partition(b"\x00")
            assert mech == b"SCRAM-SHA-256"
            (data_len,) = struct.unpack("!i", rest[:4])
            client_first = rest[4 : 4 + data_len].decode("utf-8")
            assert client_first.startswith("n,,")
            client_first_bare = client_first[3:]
            parts = dict(
                p.split("=", 1) for p in client_first_bare.split(",") if "=" in p
            )
            client_nonce = parts["r"]
            server_nonce = client_nonce + "SrvPart9876"
            salt = b"0123456789abcdef"
            iterations = 4096
            server_first = (
                f"r={server_nonce},"
                f"s={base64.b64encode(salt).decode('ascii')},i={iterations}"
            )
            sock.sendall(self._auth(11, server_first.encode("utf-8")))
            tag, payload = self._read_tagged(sock)
            assert tag == b"p"
            client_final = payload.decode("utf-8")
            final_bare, proof_b64 = client_final.rsplit(",p=", 1)
            assert final_bare == f"c=biws,r={server_nonce}"
            proof = base64.b64decode(proof_b64)
            auth_message = (
                client_first_bare + "," + server_first + "," + final_bare
            ).encode("utf-8")
            server_password = (
                "wrong-password" if self.mode == "scram_bad_password" else self.password
            )
            salted = hashlib.pbkdf2_hmac(
                "sha256", server_password.encode("utf-8"), salt, iterations
            )
            client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
            stored_key = hashlib.sha256(client_key).digest()
            client_sig = hmac.new(stored_key, auth_message, hashlib.sha256).digest()
            recovered = bytes(a ^ b for a, b in zip(proof, client_sig))
            if hashlib.sha256(recovered).digest() != stored_key:
                sock.sendall(self._error("password authentication failed"))
                return
            server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
            server_sig = hmac.new(server_key, auth_message, hashlib.sha256).digest()
            if self.mode == "scram_tampered_final":
                server_sig = bytes(32)  # forged signature
            sock.sendall(
                self._auth(
                    12, b"v=" + base64.b64encode(server_sig)
                )
                + self._auth(0)
                + self._rfq()
            )
        else:
            raise AssertionError(f"unknown mode {self.mode}")
        # Wait for Terminate ('X') or client close.
        try:
            sock.settimeout(5)
            self._read_tagged(sock)
        except (ConnectionError, OSError):
            pass

    def _serve(self):
        try:
            sock, _ = self.listener.accept()
            try:
                sock.settimeout(5)
                self._handle(sock)
            finally:
                sock.close()
        except Exception as exc:  # noqa: BLE001 - surfaced via self.error
            self.error = exc
        finally:
            self.listener.close()

    def stop(self):
        self.thread.join(timeout=5)


class TestAuthHandshake(unittest.TestCase):
    """Full startup+auth exchanges against an in-process fake gateway."""

    def _connect(self, gw, pw="s3cret"):
        kwargs = dict(
            host="127.0.0.1", port=gw.port, user="u",
            database="d", sslmode="disable", connect_timeout=5,
        )
        kwargs["password"] = pw
        return connect(**kwargs)

    def test_trust(self):
        gw = _FakeGateway("trust")
        try:
            conn = self._connect(gw)
            self.assertFalse(conn.closed)
            conn.close()
        finally:
            gw.stop()
        self.assertIsNone(gw.error)

    def test_cleartext(self):
        gw = _FakeGateway("cleartext")
        try:
            conn = self._connect(gw)
            conn.close()
        finally:
            gw.stop()
        self.assertIsNone(gw.error)

    def test_md5(self):
        gw = _FakeGateway("md5")
        try:
            conn = self._connect(gw)
            conn.close()
        finally:
            gw.stop()
        self.assertIsNone(gw.error)

    def test_scram_sha256(self):
        gw = _FakeGateway("scram")
        try:
            conn = self._connect(gw)
            conn.close()
        finally:
            gw.stop()
        self.assertIsNone(gw.error)

    def test_scram_wrong_password_raises(self):
        gw = _FakeGateway("scram_bad_password")
        try:
            with self.assertRaises(OperationalError):
                self._connect(gw)
        finally:
            gw.stop()

    def test_scram_tampered_server_final_raises(self):
        gw = _FakeGateway("scram_tampered_final")
        try:
            with self.assertRaises(OperationalError):
                self._connect(gw)
        finally:
            gw.stop()


if __name__ == "__main__":
    unittest.main()
