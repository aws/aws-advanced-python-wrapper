#  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License").
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""F3-B SP-9: SQLAlchemy async dialect registration.

Verifies the async dialect class, async resolution via the sync dialect's
``get_async_dialect_cls`` hook (single ``postgresql+aws_wrapper_psycopg`` URL
serving both sync and async), and the ``wrapper_plugins`` -> ``plugins`` URL
translation.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
import sqlalchemy.dialects.postgresql.psycopg as sa_psycopg
from sqlalchemy.dialects.postgresql.psycopg import PGDialectAsync_psycopg
from sqlalchemy.engine.url import make_url
from sqlalchemy.ext.asyncio import create_async_engine

import aws_advanced_python_wrapper.aio.psycopg as aio_wrapper_psycopg
from aws_advanced_python_wrapper.aio.wrapper import AsyncAwsWrapperConnection
from aws_advanced_python_wrapper.sqlalchemy_dialects.pg_async import (
    AwsWrapperAsyncPsycopgAdaptDBAPI, AwsWrapperPGPsycopgAsyncDialect)

# ---- Class-shape tests --------------------------------------------------


def test_async_dialect_subclasses_pgdialectasync_psycopg():
    assert issubclass(AwsWrapperPGPsycopgAsyncDialect, PGDialectAsync_psycopg)


def test_async_dialect_is_async_flag():
    assert AwsWrapperPGPsycopgAsyncDialect.is_async is True


def test_async_dialect_driver_attr():
    # Same driver name as the sync dialect: async is reached via the sync
    # dialect's get_async_dialect_cls, not a distinct URL (mirrors stock
    # psycopg, where both report driver="psycopg").
    assert AwsWrapperPGPsycopgAsyncDialect.driver == "aws_wrapper_psycopg"


def test_async_dialect_import_dbapi_returns_adapter_wrapping_aio_submodule():
    adapter = AwsWrapperPGPsycopgAsyncDialect.import_dbapi()
    assert isinstance(adapter, AwsWrapperAsyncPsycopgAdaptDBAPI)
    # The adapter exposes the wrapped aio submodule via ``.psycopg`` for
    # parity with SA's own PsycopgAdaptDBAPI attribute name.
    assert adapter.psycopg is aio_wrapper_psycopg
    # PEP 249 surface (Error, apilevel, paramstyle, ...) copied onto adapter.
    assert adapter.Error is aio_wrapper_psycopg.Error
    assert adapter.apilevel == "2.0"


def test_async_dbapi_connect_returns_adapter_that_runs_queries(mocker):
    """The connection returned by the DBAPI adapter's ``connect`` must work
    with SQLAlchemy's async cursor on every supported SQLAlchemy version.

    SQLAlchemy 2.1 builds ``AsyncAdapt_psycopg_connection`` from
    ``(dbapi, connection)`` and its cursor reads ``dbapi.ExecStatus`` to
    decide whether to buffer rows; 2.0 takes ``(connection)`` and reads a
    cursor class attribute set by ``import_dbapi``. A row-returning query
    returning no rows, or a TypeError at connect, means the adapter is out
    of step with the installed SQLAlchemy.
    """
    from psycopg.pq import ExecStatus
    from sqlalchemy.util.concurrency import greenlet_spawn

    native_cursor = MagicMock(name="native_cursor")
    native_cursor.execute = AsyncMock()
    native_cursor.fetchall = AsyncMock(return_value=[(1,)])
    native_cursor.close = AsyncMock()
    native_cursor.pgresult.status = ExecStatus.TUPLES_OK
    # psycopg's AsyncCursor.__aenter__ returns the cursor itself.
    native_cursor.__aenter__ = AsyncMock(return_value=native_cursor)
    wrapper_conn = MagicMock(name="AsyncAwsWrapperConnection")
    wrapper_conn.cursor = MagicMock(return_value=native_cursor)
    connect = mocker.patch.object(
        aio_wrapper_psycopg, "connect", AsyncMock(return_value=wrapper_conn))

    dbapi = AwsWrapperPGPsycopgAsyncDialect.import_dbapi()

    def _connect_and_query():
        adapted = dbapi.connect("host=h dbname=db", plugins="failover")
        cursor = adapted.cursor()
        cursor.execute("SELECT 1")
        return adapted, cursor.fetchall()

    adapted, rows = asyncio.run(greenlet_spawn(_connect_and_query))

    connect.assert_awaited_once_with("host=h dbname=db", plugins="failover")
    assert adapted.driver_connection is wrapper_conn
    assert rows == [(1,)]


@pytest.mark.skipif(
    not hasattr(sa_psycopg, "AsyncAdaptFallback_psycopg_connection"),
    reason="SQLAlchemy 2.1 removed the async_fallback mode")
def test_async_dbapi_connect_supports_async_fallback_on_sqlalchemy_2_0(mocker):
    """SQLAlchemy 2.0's ``async_fallback=True`` runs the connect coroutine
    outside a greenlet and returns the fallback adapter; without it the
    connect raises because ``await_only`` needs a greenlet."""
    wrapper_conn = MagicMock(name="AsyncAwsWrapperConnection")
    mocker.patch.object(
        aio_wrapper_psycopg, "connect", AsyncMock(return_value=wrapper_conn))

    # await_fallback runs the coroutine on the current event loop.
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        adapted = AwsWrapperPGPsycopgAsyncDialect.import_dbapi().connect(
            "host=h dbname=db", async_fallback="true")
    finally:
        asyncio.set_event_loop(None)
        loop.close()

    assert isinstance(adapted, sa_psycopg.AsyncAdaptFallback_psycopg_connection)
    assert adapted.driver_connection is wrapper_conn


# ---- Async resolution via get_async_dialect_cls -------------------------
# psycopg3 is a single DBAPI doing both sync and async, so there is no
# separate async registry key. A single ``postgresql+aws_wrapper_psycopg``
# URL serves both: ``create_engine`` uses the sync dialect, while
# ``create_async_engine`` resolves the async dialect via the sync dialect's
# ``get_async_dialect_cls`` hook (``URL.get_dialect(_is_async=True)``).


def test_sync_dialect_get_async_dialect_cls_returns_async():
    from aws_advanced_python_wrapper.sqlalchemy_dialects.pg import \
        AwsWrapperPGPsycopgDialect
    url = make_url("postgresql+aws_wrapper_psycopg://u:p@h:5432/db")
    assert AwsWrapperPGPsycopgDialect.get_async_dialect_cls(url) \
        is AwsWrapperPGPsycopgAsyncDialect


def test_url_get_dialect_async_resolves_async_class():
    url = make_url(
        "postgresql+aws_wrapper_psycopg://u:p@h:5432/db?wrapper_dialect=aurora-pg"
    )
    # create_async_engine drives this path with _is_async=True.
    assert url.get_dialect(_is_async=True) is AwsWrapperPGPsycopgAsyncDialect


def test_url_get_dialect_sync_resolves_sync_class():
    from aws_advanced_python_wrapper.sqlalchemy_dialects.pg import \
        AwsWrapperPGPsycopgDialect
    url = make_url(
        "postgresql+aws_wrapper_psycopg://u:p@h:5432/db?wrapper_dialect=aurora-pg"
    )
    # create_engine drives this path with _is_async=False (the default).
    assert url.get_dialect() is AwsWrapperPGPsycopgDialect


# ---- URL kwargs passthrough --------------------------------------------


def test_async_url_query_args_flow_through_to_async_wrapper_connect(mocker):
    """URL query args (incl. ``wrapper_plugins`` alias) reach
    ``AsyncAwsWrapperConnection.connect`` unaltered except for the
    alias rename."""
    fake_raw_conn = MagicMock()
    fake_raw_conn.close = AsyncMock()

    mock_connect = mocker.patch.object(
        AsyncAwsWrapperConnection,
        "connect",
        new_callable=AsyncMock,
        return_value=fake_raw_conn,
    )

    async def _body() -> None:
        engine = create_async_engine(
            "postgresql+aws_wrapper_psycopg://u:p@h:5432/db"
            "?wrapper_dialect=aurora-pg&wrapper_plugins=failover,efm"
        )
        try:
            async with engine.connect():
                pass
        except Exception:
            # The MagicMock conn may not satisfy every SA probe; we care only
            # that AsyncAwsWrapperConnection.connect was invoked with the right
            # kwargs.
            pass
        finally:
            await engine.dispose()

    asyncio.run(_body())

    assert mock_connect.called, "AsyncAwsWrapperConnection.connect was never invoked"
    _args, kwargs = mock_connect.call_args
    assert kwargs.get("wrapper_dialect") == "aurora-pg"
    assert kwargs.get("plugins") == "failover,efm"
    assert "wrapper_plugins" not in kwargs, (
        "dialect should have renamed wrapper_plugins -> plugins before the connect call"
    )


def test_async_dialect_create_connect_args_renames_wrapper_plugins():
    """Unit-level check: create_connect_args renames the alias even when
    invoked directly (no engine involved)."""
    dialect = AwsWrapperPGPsycopgAsyncDialect()
    url = make_url(
        "postgresql+aws_wrapper_psycopg://u:p@h:5432/db"
        "?wrapper_dialect=aurora-pg&wrapper_plugins=failover"
    )
    _args, kwargs = dialect.create_connect_args(url)
    assert kwargs.get("wrapper_dialect") == "aurora-pg"
    assert kwargs.get("plugins") == "failover"
    assert "wrapper_plugins" not in kwargs


# ---- _type_info_fetch unwrap (async) -----------------------------------


def test_async_dialect_type_info_fetch_unwraps_target_connection(mocker):
    """Regression guard for

        TypeError: expected Connection or AsyncConnection,
                   got AsyncAwsWrapperConnection

    at ``psycopg/_typeinfo.py:90``. ``psycopg.TypeInfo.fetch`` strictly
    isinstance-checks its first argument. SA's native
    ``_type_info_fetch`` passes ``adapted.driver_connection`` which in
    our setup is the wrapper proxy, not the native psycopg
    AsyncConnection. Our dialect override unwraps via
    ``AsyncAwsWrapperConnection.target_connection`` before calling
    TypeInfo.fetch.
    """
    # Build the 3-layer shape SA's async path constructs:
    #   sa_connection (engine-level)
    #     .connection = AsyncAdapt_psycopg_connection (SA adapter)
    #       .driver_connection = AsyncAwsWrapperConnection (our wrapper)
    #         .target_connection = psycopg.AsyncConnection (native)
    native_conn = MagicMock(name="native_psycopg_AsyncConnection")
    wrapper = MagicMock(name="AsyncAwsWrapperConnection")
    wrapper.target_connection = native_conn

    # SQLAlchemy 2.1's adapter has no ``await_`` method, so the spec
    # leaves it out; the dialect must use the module-level await_only.
    adapted = MagicMock(name="AsyncAdapt_psycopg_connection",
                        spec=["driver_connection"])
    adapted.driver_connection = wrapper
    mocker.patch(
        "aws_advanced_python_wrapper.sqlalchemy_dialects.pg_async.await_only",
        side_effect=lambda coro: "type-info-sentinel")

    sa_connection = MagicMock()
    sa_connection.connection = adapted

    fetch_mock = mocker.patch(
        "psycopg.types.TypeInfo.fetch", return_value="raw-fetch-result")

    dialect = AwsWrapperPGPsycopgAsyncDialect()
    result = dialect._type_info_fetch(sa_connection, "hstore")

    # await_ returned the sentinel (confirming the result flows through).
    assert result == "type-info-sentinel"
    # TypeInfo.fetch was called with the NATIVE, not our wrapper.
    fetch_mock.assert_called_once()
    called_arg = fetch_mock.call_args.args[0]
    assert called_arg is native_conn, (
        "TypeInfo.fetch must receive the native psycopg connection, "
        "not our AsyncAwsWrapperConnection proxy")
    # And the second arg is the type name.
    assert fetch_mock.call_args.args[1] == "hstore"


# ---- do_execute sync-contract (SA-creator ResourceClosedError) ----------


def test_async_failover_rewrap_do_execute_is_synchronous():
    """Regression guard for the ``sqlalchemy_creator_*`` ResourceClosedError.

    SQLAlchemy calls ``dialect.do_execute(...)`` SYNCHRONOUSLY inside a
    greenlet (the async work is bridged inside SA's ``AsyncAdapt_*_cursor
    .execute``, itself a sync method using ``await_only``). If our async
    mixin's ``do_execute`` were ``async def`` it would only build a coroutine
    SA never awaits -- the query would never run, the cursor would have no
    result, ``description`` would be ``None`` and SA raises ResourceClosedError
    from ``dialect.initialize``'s ``SELECT version()``. So these MUST be sync.
    """
    import inspect

    from aws_advanced_python_wrapper.sqlalchemy_dialects._exception_handling import \
        _AsyncDriverErrorNormalizeMixin
    assert not inspect.iscoroutinefunction(
        _AsyncDriverErrorNormalizeMixin.do_execute)
    assert not inspect.iscoroutinefunction(
        _AsyncDriverErrorNormalizeMixin.do_executemany)


def test_async_mixin_runs_parent_and_passes_failover_errors_through():
    import pytest

    from aws_advanced_python_wrapper.errors import (
        FailoverFailedError, FailoverSuccessError,
        TransactionResolutionUnknownError)
    from aws_advanced_python_wrapper.sqlalchemy_dialects._exception_handling import \
        _AsyncDriverErrorNormalizeMixin

    calls = []

    class _Parent:
        def do_execute(self, cursor, statement, parameters, context=None):
            calls.append((statement, parameters))

    class _Dialect(_AsyncDriverErrorNormalizeMixin, _Parent):
        pass

    # Synchronous call actually invokes the parent => the query runs.
    _Dialect().do_execute(MagicMock(), "select 1", None)
    assert calls == [("select 1", None)]

    # Regression guard. The wrapper's failover errors MUST reach SQLAlchemy
    # unchanged. An earlier version of this mixin re-raised FailoverSuccessError
    # as pep249.OperationalError, which (a) replaced DBAPIError.orig, breaking
    # the documented ``isinstance(err.orig, FailoverSuccessError)`` idiom, and
    # (b) hid the error from the dialects' is_disconnect override, so upstream's
    # ``e.errno`` probe raised AttributeError from a call site SQLAlchemy does
    # not guard -- the consumer's ``except DBAPIError`` never ran.
    for err_cls in (FailoverSuccessError, TransactionResolutionUnknownError,
                    FailoverFailedError):
        raised = err_cls("failover")

        class _ParentRaises:
            def do_execute(self, *a, **k):
                raise raised  # noqa: B023

        class _DialectRaises(_AsyncDriverErrorNormalizeMixin, _ParentRaises):
            pass

        with pytest.raises(err_cls) as exc_info:
            _DialectRaises().do_execute(MagicMock(), "select 1", None)
        assert exc_info.value is raised, (
            f"do_execute replaced {err_cls.__name__} with "
            f"{type(exc_info.value).__name__}; DBAPIError.orig would no longer "
            f"be the wrapper's own error")


def test_async_dialect_type_info_fetch_falls_through_without_wrapper(mocker):
    """If ``driver_connection`` is already a native psycopg AsyncConnection
    (no wrapper in the middle), pass it through unchanged -- don't break
    SA configurations that bypass our wrapper."""
    class _NativeLike:
        pass
    native = _NativeLike()

    adapted = MagicMock(spec=["driver_connection"])
    adapted.driver_connection = native
    mocker.patch(
        "aws_advanced_python_wrapper.sqlalchemy_dialects.pg_async.await_only",
        side_effect=lambda coro: "ok")

    sa_connection = MagicMock()
    sa_connection.connection = adapted

    fetch_mock = mocker.patch(
        "psycopg.types.TypeInfo.fetch", return_value="raw")

    AwsWrapperPGPsycopgAsyncDialect()._type_info_fetch(
        sa_connection, "hstore")

    called_arg = fetch_mock.call_args.args[0]
    assert called_arg is native


def test_async_dialect_do_ping_runs_select_one_on_target_connection():
    """``pool_pre_ping`` must reach the native connection without the
    adapter's ``await_`` method, which SQLAlchemy 2.1 removed; a ping that
    returns False makes the pool discard every healthy connection."""
    from sqlalchemy.util.concurrency import greenlet_spawn

    native = MagicMock(name="native_psycopg_AsyncConnection")
    native.execute = AsyncMock()
    wrapper = MagicMock(name="AsyncAwsWrapperConnection")
    wrapper.target_connection = native
    adapted = MagicMock(spec=["driver_connection"])
    adapted.driver_connection = wrapper

    dialect = AwsWrapperPGPsycopgAsyncDialect()
    assert asyncio.run(greenlet_spawn(dialect.do_ping, adapted)) is True
    native.execute.assert_awaited_once_with("SELECT 1")


# ---- is_disconnect classification ---------------------------------------


def test_async_dialects_classify_the_connection_lifetime_error_family():
    """Only a successful reconnect leaves the pool slot's wrapper usable.

    The close action and a failed reconnect leave nothing to reuse, and none
    of the three carry the driver attributes upstream's ``is_disconnect``
    probes, so they have to be classified before falling through.
    """
    from aws_advanced_python_wrapper.errors import (
        ConnectionLifetimeExpiredError, ConnectionLifetimeFailedError,
        ConnectionLifetimeSuccessError)
    from aws_advanced_python_wrapper.sqlalchemy_dialects.mysql_async import \
        AwsWrapperMySQLAiomysqlAsyncDialect

    for dialect_cls in (AwsWrapperPGPsycopgAsyncDialect,
                        AwsWrapperMySQLAiomysqlAsyncDialect):
        d = dialect_cls.__new__(dialect_cls)
        assert d.is_disconnect(ConnectionLifetimeSuccessError("x"), None, None) is False
        assert d.is_disconnect(ConnectionLifetimeExpiredError("x"), None, None) is True
        assert d.is_disconnect(ConnectionLifetimeFailedError("x"), None, None) is True
