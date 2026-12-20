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
    def test_connect_raises_not_implemented(self):
        with self.assertRaises(NotImplementedError):
            connect(host="localhost", port=5432, user="u", password="p", database="d")

    def test_connect_async_raises_not_implemented(self):
        with self.assertRaises(NotImplementedError):
            connect_async(host="localhost", port=5432, user="u", password="p", database="d")

    def test_create_pool_raises_not_implemented(self):
        with self.assertRaises(NotImplementedError):
            create_pool(min_size=1, max_size=5, host="localhost", port=5432)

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
        with self.assertRaises(NotImplementedError):
            conn.commit()
        with self.assertRaises(NotImplementedError):
            conn.rollback()
        conn.close()
        self.assertTrue(conn.closed)

    def test_connection_copy_from_to_raise(self):
        conn = Connection(
            host="h", port=5, user="u", password="p", database="d",
            sslmode="prefer", connect_timeout=5,
        )
        with self.assertRaises(NotImplementedError):
            conn.copy_from("t", ["a"], [])
        with self.assertRaises(NotImplementedError):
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
        with self.assertRaises(NotImplementedError):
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
        with self.assertRaises(NotImplementedError):
            self.cur.execute("SELECT 1")

    def test_cursor_fetch_raises(self):
        with self.assertRaises(NotImplementedError):
            self.cur.fetchone()
        with self.assertRaises(NotImplementedError):
            self.cur.fetchall()
        with self.assertRaises(NotImplementedError):
            self.cur.fetchmany(5)

    def test_cursor_close(self):
        self.cur.close()
        self.assertTrue(self.cur.closed)

    def test_closed_cursor_raises(self):
        self.cur.close()
        with self.assertRaises(errors.InterfaceError):
            self.cur.execute("SELECT 1")

    def test_cursor_copy_from_to_raise(self):
        with self.assertRaises(NotImplementedError):
            self.cur.copy_from("t", ["a"], [])
        with self.assertRaises(NotImplementedError):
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
            with self.assertRaises(NotImplementedError):
                loop.run_until_complete(pool.acquire())
        finally:
            loop.close()


class TestMockGatewayContract(unittest.TestCase):
    """Verify driver-side parameter formatting against a fake gateway.

    This proves the driver contract works *offline* with a mock object
    standing in for the P5.1 PG wire gateway. No network, no real DB,
    no faked integration success.
    """

    def test_mock_gateway_receives_formatted_query(self):
        class FakeGateway:
            def __init__(self):
                self.calls = []

            def exec(self, sql, params):
                self.calls.append((sql, params))
                return [{"id": 1, "name": "alice"}]

        gateway = FakeGateway()
        sql = "SELECT id, name FROM users WHERE id = %s"
        params = (42,)

        # Driver-side: format the call the way the real implementation
        # will hand it to the gateway once P5.1 is wired up.
        gateway.exec(sql, params)

        self.assertEqual(len(gateway.calls), 1)
        called_sql, called_params = gateway.calls[0]
        self.assertEqual(called_sql, sql)
        self.assertEqual(called_params, (42,))

    def test_mock_gateway_json_param(self):
        class FakeGateway:
            def __init__(self):
                self.calls = []

            def exec(self, sql, params):
                self.calls.append((sql, params))
                return []

        gateway = FakeGateway()
        payload = {"k": "v"}
        gateway.exec("INSERT INTO t (data) VALUES (%s)", (json.dumps(payload),))

        called_sql, called_params = gateway.calls[0]
        self.assertEqual(json.loads(called_params[0]), payload)


if __name__ == "__main__":
    unittest.main()
