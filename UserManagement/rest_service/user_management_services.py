# run this application as module: python.exe -m swarch.rest_service.user_management_services

import atexit
from flask import Flask, jsonify, request, g
from flask_cors import CORS
import jwt
from jwt import ExpiredSignatureError, InvalidTokenError
from functools import wraps
import dotenv
import os
from ..utilities import db_connection_factory as db_factory
from . import user_management_definition as umd
from ..utilities.outbox_publisher import start_outbox_publisher, enqueue_wakeup
from ..utilities.republish_user_consumer import start_republish_consumer
from ..grpc_server.server import start_grpc_server


dotenv.load_dotenv(dotenv_path="./UserManagement/.env")


def create_app():
    app = Flask(__name__)
    CORS(app)
    app.config['JWT_SECRET_KEY']=os.getenv('JWT_SECRET_KEY','DEFAULT-SECRET-KEY')
    app.config['JWT_ISSUER']=os.getenv('JWT_ISSUER','DEFAULT-ISSUER')
    app.config['JWT_AUDIENCE']=os.getenv('JWT_AUDIENCE','DEFAULT-AUDIENCE')
    app.config['JWT_ALGORITHMS']=os.getenv('JWT_ALGORITHMS','HS256')
    app.config['JWT_ACCESS_TTL_MINUTES']=int(os.getenv('JWT_ACCESS_TTL_MINUTES','120'))

    app.config['ENCODE_ID_KEY']=os.getenv('ENCODE_ID_KEY','DEFAULT-KEY').zfill(32).encode('utf-8')[:32]
    app.config['ENCODE_ID_IV']=os.getenv('ENCODE_ID_IV','DEFAULT-IV').zfill(16).encode('utf-8')[:16]

    # app.config['API_TITLE']='User Management API'
    # app.config['API_VERSION']='v1'
    # app.config['OPENAPI_VERSION']='3.0.2'
    # app.config['OPENAPI_URL_PREFIX']='/'
    # app.config['OPENAPI_SWAGGER_UI_PATH']="/docs"
    # app.config['OPENAPI_SWAGGER_UI_URL']="https://cdn.jsdelivr.net/npm/swagger-ui-dist/"
    # app.config["API_SPEC_OPTIONS"] = {
    #     "components": {
    #         "securitySchemes": {
    #             "bearerAuth": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}
    #         }
    #     }
    # }

    # Create Postgres Connection Pool
    connection_pool = db_factory.get_user_connection_pool()

    # Start Outbox Publisher
    # To avoid accidentally starting publisher twice (Flask Dev Server)
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    if (os.environ.get("WERKZEUG_RUN_MAIN") == "true") and debug_mode:
        start_outbox_publisher()
        start_republish_consumer()
        start_grpc_server()

    return app, connection_pool


app, connection_pool = create_app()


@atexit.register
def close_connection_pool():
    if connection_pool:
        connection_pool.closeall()


def token_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        auth_header = request.headers.get('Authorization', '')
        parts = auth_header.split()
        if len(parts) != 2 or parts[0].lower() != 'bearer':
            return (jsonify({'message': 'Authorization header missing or not using Bearer token'}), 401, {'WWW-Authenticate': 'Bearer realm="access"'})
        token = parts[1]
        try:
            data = jwt.decode(
                token, 
                key=app.config['JWT_SECRET_KEY'],
                issuer=app.config['JWT_ISSUER'],
                audience=app.config['JWT_AUDIENCE'], 
                algorithms=app.config['JWT_ALGORITHMS'].split(","))
        except ExpiredSignatureError:
            return (jsonify({'message': 'Token has expired'}), 401, {'WWW-Authenticate': 'Bearer error="invalid_token", error_description="expired"'})
        except InvalidTokenError:
            return (jsonify({'message': 'Token is invalid'}), 401, {'WWW-Authenticate': 'Bearer error="invalid_token"'})
        except Exception:
            return jsonify({'message': 'Authentication failed'}), 401
        g.jwt_claims = data
        return f(*args, **kwargs)
 
    return decorated


def roles_required(*required_roles: str):
    """
    Usage: @roles_required('Admin') or @roles_required('Admin', 'Owner')
    Requires that current_user has ANY of the listed roles.
    """
    def decorator(f):
        @wraps(f)
        def wrapper(*args, **kwargs):
            claims = getattr(g, 'jwt_claims', None)
            if claims is None:
                return jsonify({'message': 'Authentication required'}), 401
            user_roles = claims.get('role').split(',')
            user_roles = {r for r in user_roles if r}
            required = set(required_roles)
            if len(required.intersection(user_roles)) == 0:
                return (jsonify({'message': 'Forbidden: insufficient role', 'required': list(required)}), 403)
            return f(claims, *args, **kwargs)
        return wrapper
    return decorator


@app.route('/token', methods=['POST'])
def get_token():
    return umd.get_token(
        uname_pwd=request.get_json(),
        connection_pool=connection_pool,
        app=app
    )


@app.route('/user', methods=['GET'])
@token_required
@roles_required('Admin','Owner','User','Notifier')
def get_users(claims):
    print(claims)
    return umd.get_users(
        claims=claims, 
        connection_pool=connection_pool,
        app=app
    )


@app.route('/user', methods=['POST'])
def post_user():
    return umd.post_user(
        data=request.get_json(),
        connection_pool=connection_pool
    )


@app.route('/user/<string:frontend_id>', methods=['GET'])
@token_required
@roles_required('Admin','Owner','User','Notifier')
def get_user(claims, frontend_id):
    return umd.get_user(
        claims=claims,
        frontend_id=frontend_id,
        connection_pool=connection_pool,
        app=app
    )


@app.route('/user/<string:frontend_id>', methods=['DELETE'])
@token_required
@roles_required('Admin','Owner','User')
def delete_user(claims, frontend_id):
    return umd.delete_user(
        claims=claims,
        frontend_id=frontend_id,
        connection_pool=connection_pool,
        app=app
    )
        

@app.route('/user/<string:frontend_id>', methods=['PATCH'])
@token_required
@roles_required('Admin','Owner','User')
def patch_user(claims, frontend_id):
    return umd.patch_user(
        claims=claims,
        frontend_id=frontend_id,
        data=request.get_json(),
        connection_pool=connection_pool,
        app=app
    )


@app.route('/user/<string:frontend_id>', methods=['PUT'])
@token_required
@roles_required('Admin','Owner','User')
def put_user(claims, frontend_id):
    return umd.put_user(
        claims=claims,
        frontend_id=frontend_id,
        data=request.get_json(),
        connection_pool=connection_pool,
        app=app
    )


@app.route('/health', methods=['GET'])
def get_health():
    return "", 200


if __name__ == '__main__':
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    app.run(debug=debug_mode, host='0.0.0.0', port=os.getenv('REST_PORT'))