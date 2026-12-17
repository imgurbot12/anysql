"""
Base UnitTests for Database Backends
"""
import socket
from datetime import datetime, timedelta
from functools import lru_cache
from typing import ClassVar, Tuple, Union
from unittest import IsolatedAsyncioTestCase, TestCase

from .. import AsyncDatabase, Database

#** Variables **#
__all__ = ['INIT', 'DEINIT', 'DbTests', 'AsyncDatabase', 'db_closed']

INIT = """
CREATE TABLE Testing (
    PersonId  INT,
    Firstname VARCHAR(100),
    Lastname  VARCHAR(100),
    DoB       DATETIME
);
CREATE INDEX IF NOT EXISTS Testing_1 ON Testing (PersonId);
"""

DEINIT = """
DROP TABLE Testing;
"""

#** Functions **#

@lru_cache
def db_closed(port: int) -> bool:
    """
    Check if the given port is open or not
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        return s.connect_ex(('localhost', port)) != 0

#** Classes **#

class DbTests(TestCase):
    address:  ClassVar[str]
    datetime: ClassVar[bool] = True
    init:     ClassVar[str]  = INIT
    deinit:   ClassVar[str]  = DEINIT

    date_of_birth: 'datetime'
    billy:         Tuple[int, str, str, Union['datetime', str]]
    bob:           Tuple[int, str, str, Union['datetime', str]]

    def setUp(self) -> None:
        self.db = Database(self.address)
        self.db.connect()
        self.db.execute_script(self.init)

        now  = datetime.now().replace(microsecond=0)
        date = now if self.datetime else now.isoformat(' ')
        self.date_of_birth = now - timedelta(days=365 * 50)
        self.billy         = (1, 'Billy', 'Smith', date)
        self.bob           = (2, 'Bob', 'Jones', date)

    def tearDown(self) -> None:
        self.db.execute_script(self.deinit);
        self.db.disconnect()

    def test_fetch_one(self):
        """
        Ensure fetch-one works as intended
        """
        rec = self.db.fetch_one('SELECT * FROM Testing')
        self.assertIsNone(rec)

    def test_fetch_all(self):
        """
        Ensure fetch-all works as intended
        """
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    def test_execute(self):
        """
        Ensure execute works as intended
        """
        with self.subTest('insert'):
            sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
            c1  = self.db.execute(sql, self.billy)
            self.assertEqual(c1, 1)
            rec = self.db.fetch_all('SELECT * FROM Testing')
            self.assertListEqual(rec, [self.billy, ])

            c2 = self.db.execute(sql, self.bob)
            self.assertEqual(c2, 1)
            rec = self.db.fetch_all('SELECT * FROM Testing')
            self.assertListEqual(rec, [self.billy, self.bob])

        with self.subTest('update'):
            c1    = self.db.execute('UPDATE Testing SET PersonId=3 WHERE PersonId=1')
            c2    = self.db.execute('UPDATE Testing SET PersonId=3 WHERE PersonId=1')
            billy = (3, *self.billy[1:])
            self.assertEqual(c1, 1)
            self.assertEqual(c2, 0)

            rec = self.db.fetch_all('SELECT * FROM Testing ORDER BY PersonId')
            self.assertListEqual(rec, [self.bob, billy])
            rec = self.db.fetch_one('SELECT * FROM Testing WHERE PersonId=3')
            self.assertEqual(rec, billy)

        with self.subTest('delete'):
            c1 = self.db.execute('DELETE FROM Testing WHERE PersonId=3')
            c2 = self.db.execute('DELETE FROM Testing WHERE PersonId=3')
            self.assertEqual(c1, 1)
            self.assertEqual(c2, 0)

            rec = self.db.fetch_all('SELECT * FROM Testing ORDER BY PersonId')
            self.assertListEqual(rec, [self.bob])
            rec = self.db.fetch_one('SELECT * FROM Testing WHERE PersonId=3')
            self.assertIsNone(rec)

    def test_execute_many(self):
        """
        Ensure execute_many works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        self.db.execute_many(sql, [self.billy, self.bob])

        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.billy, self.bob])

    def test_tx_default(self):
        """
        Ensure transaction default commits on success
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction():
            self.db.execute(sql, self.bob)
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    def test_tx_default_error(self):
        """
        Ensure transaction default rolls-back on error
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.assertRaises(RuntimeError):
            with self.db.transaction():
                self.db.execute(sql, self.bob)
                raise RuntimeError('no commit 4 u')
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    def test_tx_default_commit(self):
        """
        Ensure transaction default commit works
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction() as tr:
            self.db.execute(sql, self.bob)
            tr.commit()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    def test_tx_default_rollback(self):
        """
        Ensure transaction default rollback works
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction() as tr:
            self.db.execute(sql, self.bob)
            tr.rollback()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    def test_tx_force_rollback(self):
        """
        Ensure transaction `force_rollback` rolls-back by default
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction(force_rollback=True) as tr:
            self.db.execute(sql, self.bob)
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    def test_tx_force_rollback_error(self):
        """
        Ensure transaction `force_rollback` with error rolls-back by default
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.assertRaises(RuntimeError):
            with self.db.transaction(force_rollback=True) as tr:
                self.db.execute(sql, self.bob)
                raise RuntimeError('error')
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    def test_tx_force_rollback_commit(self):
        """
        Ensure transaction `force_rollback` commit works
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction(force_rollback=True) as tr:
            self.db.execute(sql, self.bob)
            tr.commit()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    def test_tx_double(self):
        """
        Ensure double transaction works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction() as tr:
            self.db.execute(sql, self.bob)
            with self.db.transaction() as tr2:
                self.db.execute(sql, self.billy)
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob, self.billy])

    def test_tx_double_commit(self):
        """
        Ensure double transaction with commit works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction() as tr:
            self.db.execute(sql, self.bob)
            with self.db.transaction(force_rollback=True) as tr2:
                self.db.execute(sql, self.billy)
                tr2.commit()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob, self.billy])

    def test_tx_double_rollback(self):
        """
        Ensure double transaction with rollback works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction() as tr:
            self.db.execute(sql, self.bob)
            with self.db.transaction() as tr2:
                self.db.execute(sql, self.billy)
                tr2.rollback()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    def test_tx_double_outer_rollback(self):
        """
        Ensure double transaction with outer rollback works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.db.transaction() as tr:
            self.db.execute(sql, self.bob)
            with self.db.transaction() as tr2:
                self.db.execute(sql, self.billy)
                tr2.commit()
            tr.rollback()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

class AsyncDbTests(IsolatedAsyncioTestCase):
    address:  ClassVar[str]
    datetime: ClassVar[bool] = True
    init:     ClassVar[str]  = INIT
    deinit:   ClassVar[str]  = DEINIT

    date_of_birth: 'datetime'
    billy:         Tuple[int, str, str, Union['datetime', str]]
    bob:           Tuple[int, str, str, Union['datetime', str]]

    async def asyncSetUp(self) -> None:
        self.db = AsyncDatabase(self.address)
        await self.db.connect()
        await self.db.execute_script(self.init)

        now  = datetime.now().replace(microsecond=0)
        date = now if self.datetime else now.isoformat(' ')
        self.date_of_birth = now - timedelta(days=365 * 50)
        self.billy         = (1, 'Billy', 'Smith', date)
        self.bob           = (2, 'Bob', 'Jones', date)

    async def asyncTearDown(self) -> None:
        await self.db.execute(self.deinit);
        await self.db.disconnect()

    async def test_fetch_one(self):
        """
        Ensure fetch-one works as intended
        """
        rec = await self.db.fetch_one('SELECT * FROM Testing')
        self.assertIsNone(rec)

    async def test_fetch_all(self):
        """
        Ensure fetch-all works as intended
        """
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    async def test_execute(self):
        """
        Ensure execute works as intended
        """
        with self.subTest('insert'):
            sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
            c1  = await self.db.execute(sql, self.billy)
            self.assertEqual(c1, 1)
            rec = await self.db.fetch_all('SELECT * FROM Testing')
            self.assertListEqual(rec, [self.billy, ])

            c2 = await self.db.execute(sql, self.bob)
            self.assertEqual(c2, 1)
            rec = await self.db.fetch_all('SELECT * FROM Testing')
            self.assertListEqual(rec, [self.billy, self.bob])

        with self.subTest('update'):
            sql   = 'UPDATE Testing SET PersonId=3 WHERE PersonId=1'
            c1    = await self.db.execute(sql)
            c2    = await self.db.execute(sql)
            billy = (3, *self.billy[1:])
            self.assertEqual(c1, 1)
            self.assertEqual(c2, 0)

            rec = await self.db.fetch_all('SELECT * FROM Testing ORDER BY PersonId')
            self.assertListEqual(rec, [self.bob, billy])
            rec = await self.db.fetch_one('SELECT * FROM Testing WHERE PersonId=3')
            self.assertEqual(rec, billy)

        with self.subTest('delete'):
            sql = 'DELETE FROM Testing WHERE PersonId=3'
            c1  = await self.db.execute(sql)
            c2  = await self.db.execute(sql)
            self.assertEqual(c1, 1)
            self.assertEqual(c2, 0)

            rec = await self.db.fetch_all('SELECT * FROM Testing ORDER BY PersonId')
            self.assertListEqual(rec, [self.bob])
            rec = await self.db.fetch_one('SELECT * FROM Testing WHERE PersonId=3')
            self.assertIsNone(rec)

    async def test_execute_many(self):
        """
        Ensure execute_many works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        await self.db.execute_many(sql, [self.billy, self.bob])

        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.billy, self.bob])

    async def test_tx_default(self):
        """
        Ensure transaction default commits on success
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction():
            await self.db.execute(sql, self.bob)
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    async def test_tx_default_error(self):
        """
        Ensure transaction default rolls-back on error
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.assertRaises(RuntimeError):
            async with self.db.transaction():
                await self.db.execute(sql, self.bob)
                raise RuntimeError('no commit 4 u')
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    async def test_tx_default_commit(self):
        """
        Ensure transaction default commit works
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction() as tr:
            await self.db.execute(sql, self.bob)
            await tr.commit()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    async def test_tx_default_rollback(self):
        """
        Ensure transaction default rollback works
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction() as tr:
            await self.db.execute(sql, self.bob)
            await tr.rollback()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    async def test_tx_force_rollback(self):
        """
        Ensure transaction `force_rollback` rolls-back by default
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction(force_rollback=True) as tr:
            await self.db.execute(sql, self.bob)
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    async def test_tx_force_rollback_error(self):
        """
        Ensure transaction `force_rollback` with error rolls-back by default
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        with self.assertRaises(RuntimeError):
            async with self.db.transaction(force_rollback=True) as tr:
                await self.db.execute(sql, self.bob)
                raise RuntimeError('error')
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    async def test_tx_force_rollback_commit(self):
        """
        Ensure transaction `force_rollback` commit works
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction(force_rollback=True) as tr:
            await self.db.execute(sql, self.bob)
            await tr.commit()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    async def test_tx_double(self):
        """
        Ensure double transaction works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction() as tr:
            await self.db.execute(sql, self.bob)
            async with self.db.transaction() as tr2:
                await self.db.execute(sql, self.billy)
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob, self.billy])

    async def test_tx_double_commit(self):
        """
        Ensure double transaction with commit works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction() as tr:
            await self.db.execute(sql, self.bob)
            async with self.db.transaction(force_rollback=True) as tr2:
                await self.db.execute(sql, self.billy)
                await tr2.commit()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob, self.billy])

    async def test_tx_double_rollback(self):
        """
        Ensure double transaction with rollback works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction() as tr:
            await self.db.execute(sql, self.bob)
            async with self.db.transaction() as tr2:
                await self.db.execute(sql, self.billy)
                await tr2.rollback()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [self.bob])

    async def test_tx_double_outer_rollback(self):
        """
        Ensure double transaction with outer rollback works as intended
        """
        sql = 'INSERT INTO Testing VALUES (?, ?, ?, ?)'
        async with self.db.transaction() as tr:
            await self.db.execute(sql, self.bob)
            async with self.db.transaction() as tr2:
                await self.db.execute(sql, self.billy)
                await tr2.commit()
            await tr.rollback()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

