# run this application as module: python.exe -m swarch.grpc_server.server

import grpc
import atexit
from concurrent import futures
from . import grpc_user_management_service_pb2 as pb2
from . import grpc_user_management_service_pb2_grpc as pb2_grpc
from . import auth
import dotenv
import os
from .auth import token_claims_ctx
from ..utilities import db_connection_factory as db_factory, cryrpographic_manager as cm
from psycopg2 import sql
import threading

dotenv.load_dotenv(dotenv_path='./swarch/.env')

def init_app():
    config: dict = {}

    config['JWT_SECRET_KEY']=os.getenv('JWT_SECRET_KEY','DEFAULT-SECRET-KEY')
    config['JWT_ISSUER']=os.getenv('JWT_ISSUER','DEFAULT-ISSUER')
    config['JWT_AUDIENCE']=os.getenv('JWT_AUDIENCE','DEFAULT-AUDIENCE')
    config['JWT_ALGORITHMS']=tuple(os.getenv('JWT_ALGORITHMS','HS256').split(','))
    config['JWT_ACCESS_TTL_MINUTES']=int(os.getenv('JWT_ACCESS_TTL_MINUTES','120'))

    config['ENCODE_ID_KEY']=os.getenv('ENCODE_ID_KEY','DEFAULT-KEY').zfill(32).encode('utf-8')[:32]
    config['ENCODE_ID_IV']=os.getenv('ENCODE_ID_IV','DEFAULT-IV').zfill(16).encode('utf-8')[:16]

    config['GRPC_PORT']=int(os.getenv('GRPC_PORT', '50051'))
    config['GRPC_MAX_WORKERS']=int(os.getenv('GRPC_MAX_WORKERS'))

    connection_pool = db_factory.get_user_connection_pool()
    return config, connection_pool

config, connection_pool = init_app()

@atexit.register
def close_connection_pool():
    if connection_pool:
        connection_pool.closeall()

class UserManagementService(pb2_grpc.UserManagementServiceServicer): # inherite from UserManagementServiceServicer
    def __init__(self):
        pass

    def GetUser(self, request: pb2.GetUserRequest, context) -> pb2.User:
        claims = token_claims_ctx.get()
        caller_role = (claims or {}).get('role')
        caller_sub  = (claims or {}).get('sub')

        id = cm.decode_frontend_id(request.id.strip(), config['ENCODE_ID_KEY'], config['ENCODE_ID_IV'])
        claims_id = cm.decode_frontend_id(caller_sub, config['ENCODE_ID_KEY'], config['ENCODE_ID_IV'])
        if ((caller_role != 'Admin') and (caller_role != 'Notifier')) and (claims_id != id):
            context.abort(grpc.StatusCode.PERMISSION_DENIED, f"Permission denied")
        
        result = {}
        connection = connection_pool.getconn()
        cursor = connection.cursor()
        cursor.execute("SELECT * from user_data where id=%s;", (id,))
        user_data = cursor.fetchone()
        if user_data == None:
            cursor.close()
            connection_pool.putconn(connection)
            context.abort(grpc.StatusCode.NOT_FOUND, f"user id '{id}' not found")
        else:
            result.update({
                'id':cm.encode_id(user_data[0], config['ENCODE_ID_KEY'], config['ENCODE_ID_IV']),
                'name':user_data[1], 
                'surname':user_data[2],
                'email':user_data[3],
                'role':user_data[4],
            }) 
            cursor.close()
            connection_pool.putconn(connection)
        return pb2.User(**result)

    def BatchGetUsers(self, request: pb2.BatchGetUsersRequest, context) -> pb2.BatchGetUsersResponse:
        users = []
        not_found = []

        claims = token_claims_ctx.get()
        caller_role = (claims or {}).get('role')
        caller_sub  = (claims or {}).get('sub')

        ids: list[int] = []
        for uid in request.ids:
            id = cm.decode_frontend_id(uid.strip(), config['ENCODE_ID_KEY'], config['ENCODE_ID_IV'])
            ids.append(id)
        ids = ids[:50]
        claims_id = cm.decode_frontend_id(caller_sub, config['ENCODE_ID_KEY'], config['ENCODE_ID_IV'])
    
        connection = connection_pool.getconn()
        cursor = connection.cursor()
        if (claims.get('role') != 'Admin') and (claims.get('role') != 'Notifier'):
            cursor.execute("SELECT * from user_data where id=%s;", (claims_id,))
        else:
            if len(ids) > 0:
                ids_str: str = ",".join(str(x) for x in ids)
                placeholders = sql.SQL(',').join(sql.Placeholder() * len(ids))
                query = sql.SQL("SELECT * from user_data WHERE id IN ({})").format(placeholders)
                cursor.execute(query, ids)
            else:
                cursor.execute("SELECT * from user_data order by id asc;")
        while True:
            user_data = cursor.fetchone()
            if user_data == None:
                break
            ciphered_id = cm.encode_id(user_data[0], config['ENCODE_ID_KEY'], config['ENCODE_ID_IV'])
            users.append({
                'id':ciphered_id,
                'name':user_data[1], 
                'surname':user_data[2],
                'email':user_data[3],
                'role':user_data[4], 
            })
            if (user_data[0] not in ids) and (len(ids) > 0):
                not_found.append(ciphered_id)
        cursor.close()
        connection_pool.putconn(connection)

        return pb2.BatchGetUsersResponse(users=users, not_found_ids=not_found)


def serve(host: str = "[::]", port: int = 50051, max_workers: int = 10):
    ttl: int = int(config['JWT_ACCESS_TTL_MINUTES'])
    jwt_cfg = auth.JWTConfig(
        secret_or_public_key = config['JWT_SECRET_KEY'],
        algorithms           = config['JWT_ALGORITHMS'],
        issuer               = config['JWT_ISSUER'],
        audience             = config['JWT_AUDIENCE'],
        leeway_seconds       = 30,
    )

    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=max_workers),
        interceptors=[
            auth.JwtAuthInterceptor(jwt_cfg, exempt_methods={"/grpc.health.v1.Health/Check"})
        ],
    )

    pb2_grpc.add_UserManagementServiceServicer_to_server(UserManagementService(), server)
    server.add_insecure_port(f"{host}:{port}")
    server.start()
    print(f"🟢 gRPC UserService started on {host}:{port}")
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("🛑 Shutting down...")

def start_grpc_server():
    """
    Start one background gRPC services thread per process.
    Call this once during Flask app startup (after config is loaded).
    """
    t = threading.Thread(
        target = serve, 
        args   = ('[::]', config['GRPC_PORT'], config['GRPC_MAX_WORKERS']), 
        name   = "grpc-service", 
        daemon = True)
    t.start()

if __name__ == "__main__":
    serve(
        port=config['GRPC_PORT'],
        max_workers=config['GRPC_MAX_WORKERS']
    )

