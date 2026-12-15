"""
Base UnitTests for Database Backends
"""
import socket
from datetime import datetime, timedelta
from functools import lru_cache
from typing import ClassVar
from unittest import IsolatedAsyncioTestCase, TestCase

from .. import AsyncDatabase, Database

#** Variables **#
__all__ = ['INIT', 'DEINIT', 'DbTests', 'AsyncDatabase', 'db_closed']

INIT = """
DROP TABLE IF EXISTS Testing;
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

    def setUp(self) -> None:
        self.db = Database(self.address)
        self.db.connect()
        self.db.execute_script(self.init)

    def tearDown(self) -> None:
        self.db.execute_script(self.deinit);
        self.db.disconnect()

    def test_basics(self):
        """
        Ensure basic CRUD works as intended
        """
        dob = datetime.now().replace(microsecond=0) - timedelta(days=365 * 50)
        billy = (1, 'Billy', 'Smith', dob if self.datetime else dob.isoformat(' '))
        bob   = (2, 'Bob', 'Jones', dob if self.datetime else dob.isoformat(' '))

        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

        self.db.execute_many('INSERT INTO Testing VALUES (?, ?, ?, ?)', [billy, bob])
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [billy, bob])

        rec = list(self.db.fetch_yield('SELECT * FROM Testing'))
        self.assertListEqual(rec, [billy, bob])

        c1 = self.db.execute('UPDATE Testing SET PersonId=3 WHERE PersonId=1')
        c2 = self.db.execute('UPDATE Testing SET PersonId=3 WHERE PersonId=1')
        self.assertEqual(c1, 1)
        self.assertEqual(c2, 0)
        rec = self.db.fetch_all('SELECT * FROM Testing ORDER BY PersonId')
        self.assertListEqual(rec, [bob, (3, *billy[1:])])

        self.db.execute('DELETE FROM Testing');
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    def test_tx(self):
        """
        Ensure transaction behavior works as intended
        """
        dob = datetime.now().replace(microsecond=0) - timedelta(days=365 * 50)
        bob = (1, 'Bob', 'Jones', dob if self.datetime else dob.isoformat(' '))
        with self.db.transaction():
            self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [bob])

        self.db.execute('DELETE FROM Testing');
        with self.db.transaction() as tr:
            self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
            tr.rollback()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

        with self.db.transaction(force_rollback=True) as tr:
            self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

        with self.db.transaction(force_rollback=True) as tr:
            self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
            tr.commit()
        rec = self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [bob])

class AsyncDbTests(IsolatedAsyncioTestCase):
    address:  ClassVar[str]
    datetime: ClassVar[bool] = True
    init:     ClassVar[str]  = INIT
    deinit:   ClassVar[str]  = DEINIT

    async def asyncSetUp(self) -> None:
        self.db = AsyncDatabase(self.address)
        await self.db.connect()
        await self.db.execute_script(self.init)

    async def asyncTearDown(self) -> None:
        await self.db.execute(self.deinit);
        await self.db.disconnect()

    async def test_basics(self):
        """
        Ensure basic CRUD works as intended
        """
        dob   = datetime.now().replace(microsecond=0) - timedelta(days=365 * 50)
        billy = (1, 'Billy', 'Smith', dob if self.datetime else dob.isoformat(' '))
        bob   = (2, 'Bob', 'Jones', dob if self.datetime else dob.isoformat(' '))

        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

        await self.db.execute_many('INSERT INTO Testing VALUES (?, ?, ?, ?)', [billy, bob])
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [billy, bob])

        rec = []
        async for record in self.db.fetch_yield('SELECT * FROM Testing'):
            rec.append(record)
        self.assertListEqual(rec, [billy, bob])

        c1 = await self.db.execute('UPDATE Testing SET PersonId=3 WHERE PersonId=1')
        c2 = await self.db.execute('UPDATE Testing SET PersonId=3 WHERE PersonId=1')
        self.assertEqual(c1, 1)
        self.assertEqual(c2, 0)
        rec = await self.db.fetch_all('SELECT * FROM Testing ORDER BY PersonId')
        self.assertListEqual(rec, [bob, (3, *billy[1:])])

        await self.db.execute('DELETE FROM Testing');
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

    async def test_tx(self):
        """
        Ensure transaction behavior works as intended
        """
        dob = datetime.now().replace(microsecond=0) - timedelta(days=365 * 50)
        bob = (1, 'Bob', 'Jones', dob if self.datetime else dob.isoformat(' '))
        async with self.db.transaction():
            await self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [bob])

        await self.db.execute('DELETE FROM Testing')
        async with self.db.transaction() as tr:
            await self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
            await tr.rollback()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

        async with self.db.transaction(force_rollback=True) as tr:
            await self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [])

        async with self.db.transaction(force_rollback=True) as tr:
            await self.db.execute('INSERT INTO Testing VALUES (?, ?, ?, ?)', bob)
            await tr.commit()
        rec = await self.db.fetch_all('SELECT * FROM Testing')
        self.assertListEqual(rec, [bob])
