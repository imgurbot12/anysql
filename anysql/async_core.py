"""
AnySQL Async Compatibility Layer
"""
import queue
import asyncio
import functools
import threading
import contextvars
from concurrent.futures import Future, ThreadPoolExecutor
from typing import (
    Any, Awaitable, Callable, List, Literal, Optional, Sequence,
    Tuple, TypeVar, Union, cast, overload)
from typing_extensions import AsyncGenerator, Self

from .uri import DatabaseURI
from .core import P, R, Connection, Database, Transaction
from .interface import Args, Record, Stmt

#** Variables **#
__all__ = ['AsyncDatabase']

Job = Tuple[asyncio.Future, Callable]

#** Classes **#

class AsyncDatabase:
    """
    AnySQL Async Thread-Safe Database Implementation
    """
    __slots__ = ('db', 'pool', 'context', '_loop')

    @overload
    def __init__(self, uri_or_db: str, cache_statements: bool = True, **kwargs):
        ...

    @overload
    def __init__(self, uri_or_db: Database):
        ...

    def __init__(self, uri_or_db: Union[str, Database],
        cache_statements: bool = True, **kwargs):
        """
        """
        self.db = uri_or_db \
            if isinstance(uri_or_db, Database) else \
            Database(uri_or_db, cache_statements, **kwargs)
        self.pool    = ThreadPoolExecutor(thread_name_prefix='anysql_')
        self.context = contextvars.ContextVar('async_connection_context')
        self._loop   = asyncio._get_running_loop()

    @property
    def uri(self) -> DatabaseURI:
        return self.db.uri

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None:
            self._loop = asyncio.get_event_loop()
        return self._loop

    def to_sync(self) -> Database:
        """
        Unwrap the Database instance back its sync version
        """
        return self.db

    async def _run_thread(self,
        func: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        """
        Run the given function in the specified thread-pool
        """
        task = functools.partial(func, *args, **kwargs)
        return await self.loop.run_in_executor(self.pool, task)

    async def connect(self):
        """
        Connect to database if not already connected
        """
        await self._run_thread(self.db.connect)

    async def disconnect(self):
        """
        Disconnect from database if not already disconnected
        """
        await self._run_thread(self.db.disconnect)

    def connection(self) -> 'AsyncConnection':
        """
        Spawn/return connection based on local thread context
        """
        try:
            return self.context.get()
        except LookupError:
            conn       = self.db.connection()
            connection = AsyncConnection(conn, self.pool, self.loop)
            self.context.set(connection)
            return connection

    async def fetch_one(self, query: Stmt, values: Args = None) -> Optional[Record]:
        """
        Fetch a single record matching the given SQL statement
        """
        async with self.connection() as conn:
            return await conn.fetch_one(query, values)

    async def fetch_all(self, query: Stmt, values: Args = None) -> List[Record]:
        """
        Fetch all the records matching the given SQL statement
        """
        async with self.connection() as conn:
            return await conn.fetch_all(query, values)

    async def fetch_yield(self,
        query: Stmt, values: Args = None) -> AsyncGenerator[Record, None]:
        """
        Fetch generator of records matching the given SQL statement
        """
        async with self.connection() as conn:
            async for record in conn.fetch_yield(query, values):
                yield record

    async def execute(self, query: Stmt, values: Args = None) -> int:
        """
        Execute the SQL statement once with the given values
        """
        async with self.connection() as conn:
            return await conn.execute(query, values)

    async def execute_many(self, query: Stmt, values: Sequence[Args]) -> None:
        """
        Execute the SQL statement with multiple sets of values
        """
        return await self._run_thread(self.db.execute_many, query, values)

    async def execute_script(self, script: Stmt) -> List[int]:
        """
        Execute all statements contained within the given script
        """
        return await self._run_thread(self.db.execute_script, script)

    def transaction(self,
        force_rollback: bool = False, **options) -> 'AsyncTransaction':
        """
        Generate transaction and return controls with the given settings
        """
        return AsyncTransaction(None, self.connection, force_rollback, **options)

class AsyncConnection:
    """
    AnySQL Async Threadsafe Connection Implementation
    """
    __slots__ = ('conn', 'queue', 'pool', 'loop', 'task', 'lock')

    task: Optional[asyncio.Future]

    def __init__(self,
        conn:    Connection,
        pool:    Optional[ThreadPoolExecutor] = None,
        loop:    Optional[asyncio.AbstractEventLoop] = None,
    ):
        self.conn  = conn
        self.queue = queue.SimpleQueue()
        self.pool  = pool or ThreadPoolExecutor(
            max_workers=1, thread_name_prefix='anysql_conn_')
        self.loop = loop or asyncio.get_running_loop()
        self.task = None
        self.lock = threading.Lock()

    async def __aenter__(self) -> Self:
        await self._run(self.conn.__enter__)
        return self

    async def __aexit__(self, *args):
        return await self._run(self.conn.__exit__, *args)

    async def fetch_one(self, query: Stmt, values: Args = None) -> Optional[Record]:
        """
        Fetch a single record matching the given SQL statement
        """
        return await self._run(self.conn.fetch_one, query, values)

    async def fetch_all(self, query: Stmt, values: Args = None) -> List[Record]:
        """
        Fetch all the records matching the given SQL statement
        """
        return await self._run(self.conn.fetch_all, query, values)

    async def fetch_yield(self,
        query: Stmt, values: Args = None) -> AsyncGenerator[Record, None]:
        """
        Fetch generator of records matching the given SQL statement
        """
        queue = asyncio.Queue()
        def task():
            for record in self.conn.fetch_yield(query, values):
                self.loop.call_soon_threadsafe(queue.put_nowait, record)
            self.loop.call_soon_threadsafe(queue.put_nowait, None)
        future = self._run(task)
        while True:
            item = await queue.get()
            if item is None:
                break
            yield item
        await future

    async def execute(self, query: Stmt, values: Args = None) -> int:
        """
        Execute the SQL statement once with the given values
        """
        return await self._run(self.conn.execute, query, values)

    async def execute_many(self, query: Stmt, values: Sequence[Args]):
        """
        Execute the SQL statement with multiple sets of values
        """
        await self._run(self.conn.execute_many, query, values)

    async def execute_script(self, script: Stmt) -> List[int]:
        """
        Execute all statements contained within the given script
        """
        return await self._run(self.conn.execute_script, script)

    def transaction(self,
        force_rollback: bool = False, **options) -> 'AsyncTransaction':
        """
        Generate transaction and return controls with the given settings
        """
        return AsyncTransaction(self, None, force_rollback, **options)

    def _start(self):
        """
        Start threaded background task for running SQL actions
        """
        if self.task is None or not self.lock.locked():
            self.task = self.loop.run_in_executor(self.pool, self._worker)

    def _run(self,
        func: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> Awaitable[R]:
        """
        Pass function to run asynchronously in background thread
        """
        future   = Future()
        function = functools.partial(func, *args, **kwargs)
        self.queue.put((future, function))
        self._start()
        return asyncio.wrap_future(future)

    def _worker(self) -> None:
        """
        Threaded background worker to run all sync SQL tasks
        """
        with self.lock:
            while self.conn._is_acquired() or not self.queue.empty():
                try:
                    job: Job = self.queue.get(timeout=0.1)
                except queue.Empty:
                    continue
                future, function = job
                try:
                    result = function()
                    future.set_result(result)
                except BaseException as exc:
                    future.set_exception(exc)

class AsyncTransaction:
    """
    AnySQL Async Thread-safe Transaction Implementation
    """
    __slots__ = ('connection', 'conn_callback',
        'force_rollback', 'options', 'transaction')

    connection:  Optional[AsyncConnection]
    transaction: Optional[Transaction]

    def __init__(self,
        connection:     Optional[AsyncConnection]               = None,
        conn_callback:  Optional[Callable[[], AsyncConnection]] = None,
        force_rollback: bool                                    = False,
        **options:      Any,
    ):
        assert connection or conn_callback, 'must set connection'
        self.connection     = connection
        self.conn_callback  = conn_callback
        self.force_rollback = force_rollback
        self.options        = options
        self.transaction    = None

    async def __aenter__(self) -> Self:
        """
        Start the transaction and return self
        """
        await self.start()
        return self

    async def __aexit__(self, *args):
        """
        Roll-back transaction on exception or forced-rollback, else commit
        """
        if self.connection and self.transaction:
            await self.connection._run(self.transaction.__exit__, *args)

    def __call__(self, func: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        """
        Allow for `@database.transaction()` decorator
        """
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            async with self:
                return await func(*args, **kwargs)
        return wrapper

    async def start(self) -> Self:
        """
        Start transaction and update internal trackers
        """
        self.connection  = self.connection or self.conn_callback() #type: ignore
        self.transaction = Transaction(
            connection=self.connection.conn,
            conn_callback=None,
            force_rollback=self.force_rollback,
            **self.options)
        await self.connection._run(self.transaction.start)
        return self

    async def commit(self) -> None:
        """
        Commit current transaction and update internal trackers
        """
        if not self.transaction or not self.connection:
            raise RuntimeError('Transaction closed')
        await self.connection._run(self.transaction.commit)

    async def rollback(self) -> None:
        """
        Roll-back current transaction and update internal trackers
        """
        if not self.transaction or not self.connection:
            raise RuntimeError('Transaction closed')
        await self.connection._run(self.transaction.rollback)
