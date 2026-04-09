from psycopg2 import pool
import os
import dotenv

if (not os.getenv('DB_USER')) or (not os.getenv('DB_PASSWORD')) or (not os.getenv('DB_DATABASE')):
    dotenv.load_dotenv('./UserManagement/.env')

def get_user_connection_pool() -> pool.SimpleConnectionPool:
    connection_pool = pool.SimpleConnectionPool(
        host=os.getenv("DB_HOST", "pgbouncer") or "pgbouncer",
        minconn=1,
        maxconn=10,
        user=os.getenv('DB_USER','DEFAULT-USER'),
        password=os.getenv('DB_PASSWORD','DEFAULT-PASSWORD'),
        port=os.getenv('DB_PORT',5432),
        database=os.getenv('DB_DATABASE','DEFAULT-DATABASE')
    )
    return connection_pool