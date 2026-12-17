## AnySQL

[![PyPI version](https://img.shields.io/pypi/v/anysql?style=for-the-badge)](https://pypi.org/project/anysql/)
[![Python versions](https://img.shields.io/pypi/pyversions/anysql?style=for-the-badge)](https://pypi.org/project/anysql/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/imgurbot12/anysql/blob/master/LICENSE)
[![Made with Love](https://img.shields.io/badge/built%20with-%E2%99%A5-orange?style=for-the-badge)](https://github.com/imgurbot12/anysql)

Lightweight, Thread-Safe, Version-Agnostic, SQL Client Implementation
inspired by [encode/databases](https://github.com/encode/databases)

### Features

* **Lightweight** - no use of sqlalchemy or other massive frameworks
* **ThreadSafe**  - implements threadsafe features for fearless concurrent usage
* **Flexible**    - acts as a standard frontend for a wide variety of SQL backends
* **Powerful**    - simple API design with powerful utilities and quality-of-life features

### Installation

```bash
$ pip install anysql           # plain install
$ pip install anysql[mysql]    # install with mysql driver
$ pip install anysql[mariadb]  # install with mariadb driver
$ pip install anysql[postgres] # install with postgres driver
```

### Examples

Synchronous API

```python
# Create a database instance, and connect to it.
from anysql import Database
database = Database('sqlite://:memory:')
database.connect()

# Create a table.
query = """CREATE TABLE HighScores (id INTEGER PRIMARY KEY, name VARCHAR(100), score INTEGER)"""
database.execute(query=query)

# Insert some data.
query = "INSERT INTO HighScores(name, score) VALUES (:name, :score)"
values = [
    {"name": "Daisy", "score": 92},
    {"name": "Neil", "score": 87},
    {"name": "Carol", "score": 43},
]
database.execute_many(query=query, values=values)

# Run a database query.
query = "SELECT * FROM HighScores"
rows = database.fetch_all(query=query)
print('High Scores:', rows)
```

Asynchronous API

```python
import asyncio

from anysql import AsyncDatabase

async def main():
    # Create a database instance, and connect to it.
    database = AsyncDatabase('sqlite://:memory:')
    await database.connect()

    # Create a table.
    query = """CREATE TABLE HighScores (id INTEGER PRIMARY KEY, name VARCHAR(100), score INTEGER)"""
    await database.execute(query=query)

    # Insert some data.
    query = "INSERT INTO HighScores(name, score) VALUES (?, ?)"
    values = [
        ("Daisy", 92),
        ("Neil", 87),
        ("Carol", 43),
    ]
    await database.execute_many(query=query, values=values)

    # Run a database query.
    query = "SELECT * FROM HighScores"
    rows = await database.fetch_all(query=query)
    print('High Scores:', rows)

asyncio.run(main())
```

Cross compatible APIs

```python
import asyncio
from anysql import AsyncDatabase, Database

sync_database = Database('sqlite://:memory:')
sync_database.connect()

async def main() -> Database:
    # AsyncDatabase provides an asynchronous wrapper around
    # the thread-safe synchronous database object. Both
    # synchronous and asynchronous instances of the same database
    # object can be used simultaniously.
    async_databse: AsyncDatabase = sync_database.to_async()

    now = await async_databse.fetch_one('SELECT datetime("now")')
    print(now)

    return async_databse.to_sync()

sync_database: Database = asyncio.run(main())
now = sync_database.fetch_one('SELECT datetime("now")')
print(now)

sync_database.disconnect()
```

### Security

It should be noted that anysql implements its own query parameterization to
allow for greater API flexibility and performance, rather than rely on
individual sql backends or relying on massive frameworks like sqlalchemy to
handle query generation.

The existing parameterization has been thoroughly tested with
[sqlmap](https://github.com/sqlmapproject/sqlmap), the world standard of
sql pentesting-tools, to prevent and detect any possible sql-injection
vulnerabilities.

The test-suite used is publicly available within the source-code repo
within the [tests](https://github.com/imgurbot12/anysql/tree/master/tests)
folder.
