"""
Testing API Server For SQL-Injection
"""
import sys
sys.path.insert(0, '../')

from contextlib import asynccontextmanager

from anysql import AsyncDatabase
from anysql.escape import mogrify

from fastapi import APIRouter, FastAPI, Request, HTTPException
from fastapi.responses import RedirectResponse
from fastapi_extras.session import SessionMiddleware

#** Variables **#

router = APIRouter()

# db = AsyncDatabase('sqlite://:memory:')
db = AsyncDatabase('mysql://test-user:test-password@localhost/test')
# db = AsyncDatabase('postgres://test-user:test-password@localhost/test')

#** Routes **#

@router.get('/')
async def home(req: Request):
    """
    Notify login status
    """
    user = req.session.get('user')
    if user is not None:
        return f'You are logged in as {user!r}'
    return 'You are NOT logged in'

@router.get('/login')
async def login(req: Request, username: str, password: str):
    """
    Check login with username and password
    """
    sql = 'SELECT id FROM Users WHERE username=? AND password=?'
    row = await db.fetch_one(sql, (username, password))
    if row is not None:
        req.session['user'] = username
        return RedirectResponse('/', status_code=303)
    raise HTTPException(401,
        f'Login Failure. Invalid Usernamee and Password: {username!r}')

@router.get('/logout')
async def logout(req: Request):
    """
    Logout if logged in
    """
    if 'user' in req.session:
        del req.session['user']
        return 'You have logged out!'
    return 'You are NOT logged in!'

@asynccontextmanager
async def lifespan(app: FastAPI):
    print('db connecting')
    await db.connect()
    await db.execute('DROP TABLE IF EXISTS Users')
    await db.execute('CREATE TABLE Users (id INTEGER PRIMARY KEY, username VARCHAR(25), password VARCHAR(50))')
    await db.execute('INSERT INTO Users VALUES (?, ?, ?)', (1, 'admin', 'admin'))
    yield
    print('db disconnecting')
    await db.disconnect()


#** Init **#
if __name__ == '__main__':
    import uvicorn

    app = FastAPI(lifespan=lifespan)
    app.include_router(router)
    app.add_middleware(SessionMiddleware)

    uvicorn.run(app)
