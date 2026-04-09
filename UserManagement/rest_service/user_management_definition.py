import bcrypt
from flask import jsonify, request
import jwt
from datetime import datetime, timedelta, timezone, UTC
from ..utilities import cryrpographic_manager as cm, utilities as util
import base64
from ..utilities.outbox import insert_outbox_event

# If this consumer and the outbox publisher run in the same process,
# we can nudge the publisher to drain after we insert the outbox row.
try:
    from ..utilities.outbox_publisher import enqueue_wakeup
except Exception:
    enqueue_wakeup = None


def get_token(uname_pwd, connection_pool, app):
    errors: dict = util.validate_credential_input_full(uname_pwd, bypass_pwd_validation=True)
    if errors:
        print(errors)
        return "Bad Request, invalid input", 400
    
    uname = uname_pwd.get('username')
    pwd = uname_pwd.get('password')

    connection = connection_pool.getconn()
    cursor = connection.cursor()
    cursor.execute("SELECT * from user_data where email=%s;", (uname,))
    a = cursor.fetchone()
    if a == None:
        cursor.close()
        connection_pool.putconn(connection)
        return jsonify({"error": "Invalid username or password"}), 401
    else:
        pwd_hash = base64.b64decode(a[5])
        pwd_salt = base64.b64decode(a[6])

        cursor.close()
        connection_pool.putconn(connection)
        
        if bcrypt.checkpw(pwd.encode("utf-8"), pwd_hash):
            print("Password is valid!")
            issue_at = datetime.now(timezone.utc)
            claim = {
                'sub':cm.encode_id(a[0], app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV']),
                'iat':issue_at,
                'nbf':issue_at,
                'exp':issue_at+timedelta(minutes=app.config['JWT_ACCESS_TTL_MINUTES']),
                'role':a[4],
                'iss':app.config['JWT_ISSUER'],
                'aud':app.config['JWT_AUDIENCE'] 
            }
            token = jwt.encode(claim,app.config['JWT_SECRET_KEY'],algorithm=app.config['JWT_ALGORITHMS']) 
            return jsonify({
                "access_token": token,
                "token_type": "Bearer",
                "expires_in": app.config['JWT_ACCESS_TTL_MINUTES'] * 60
            }), 200
        else:
            print("Invalid password.")
            return jsonify({"error": "Invalid username or password"}), 401
        

def get_users(claims, connection_pool, app):
    claims_id = cm.decode_frontend_id(claims.get('sub'),app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    
    data = {'users':[]}
    connection = connection_pool.getconn()
    cursor = connection.cursor()
    if claims.get('role') != 'Admin':
        cursor.execute("SELECT * from user_data where id=%s;", (claims_id,))
    else:
        cursor.execute("SELECT * from user_data order by id asc;")
    while True:
        user_data = cursor.fetchone()
        if user_data == None:
            break
        data['users'].append({
            'id':cm.encode_id(user_data[0], app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV']),
            'name':user_data[1], 
            'surname':user_data[2],
            'email':user_data[3],
            'role':user_data[4], 
            #'hash_pwd':a[5], 
            #'salt':a[6]
        })
    cursor.close()
    connection_pool.putconn(connection)
    return jsonify(data)


def get_user(claims, frontend_id, connection_pool, app):

    id = cm.decode_frontend_id(frontend_id,app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    claims_id = cm.decode_frontend_id(claims.get('sub'),app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    if (claims.get('role') != 'Admin') and (claims_id != id):
        return "Forbidden: insufficient role", 403
    
    data = {}
    connection = connection_pool.getconn()
    cursor = connection.cursor()
    cursor.execute("SELECT * from user_data where id=%s;", (id,))
    user_data = cursor.fetchone()
    if user_data == None:
        cursor.close()
        connection_pool.putconn(connection)
        return "", 404
    else:
        data.update({
            'id':cm.encode_id(user_data[0], app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV']),
            'name':user_data[1], 
            'surname':user_data[2],
            'email':user_data[3],
            'role':user_data[4], 
            #'hash_pwd':a[5], 
            #'salt':a[6]
        }) 
        cursor.close()
        connection_pool.putconn(connection)
        return jsonify(data)
    

def post_user(data, connection_pool):

    errors: dict = util.validate_input_full(data)
    if errors:
        return "Bad Request, invalid input", 400

    connection = connection_pool.getconn()
    cursor = connection.cursor()
    byte = data['pwd'].encode('utf8')
    salt = bcrypt.gensalt()
    hash_pwd = base64.b64encode(bcrypt.hashpw(byte,salt)).decode("utf-8")
    salt_str = base64.b64encode(salt).decode("utf-8")
    try:
        cursor.execute("""INSERT INTO user_data (name, surname, email, role, hash_pwd, salt) 
                       VALUES (%s, %s, %s, %s, %s, %s);""", (data['name'], data['surname'], data['email'],
                                                             data['role'], hash_pwd, salt_str))
        connection.commit()
        return "", 200
    except:
        connection.rollback()
        return "", 400
    finally:
        print("end post")
        connection_pool.putconn(connection)


def delete_user(claims, frontend_id, connection_pool, app):

    id = cm.decode_frontend_id(frontend_id,app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    claims_id = cm.decode_frontend_id(claims.get('sub'),app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    if (claims.get('role') != 'Admin') and (claims_id != id):
        return "Forbidden: insufficient role", 403
    
    connection = connection_pool.getconn()
    cursor = connection.cursor()
    cursor.execute("""DELETE FROM user_data WHERE id = %s;""", (id,))
    connection.commit()
    cursor.close()
    connection_pool.putconn(connection)
    return "",200


def patch_user(claims, data, frontend_id, connection_pool, app):

    id = cm.decode_frontend_id(frontend_id,app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    claims_id = cm.decode_frontend_id(claims.get('sub'),app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    if (claims.get('role') != 'Admin') and (claims_id != id):
        return "Forbidden: insufficient role", 403

    errors: dict = util.validate_input_partial(data)
    if errors:
        return "Bad Request, invalid input", 400

    # DB: id as pk, name, surname, email, role, hash_pwd, salt
    connection = connection_pool.getconn()
    cursor = connection.cursor()
    try:
        changed = {}
        for key in data:
            if key == 'name':
                cursor.execute("""UPDATE user_data SET name = %s WHERE id = %s;""", (data[key], id))
                changed['name'] = data[key]
            elif key == 'surname':
                cursor.execute("""UPDATE user_data SET surname = %s WHERE id = %s;""", (data[key], id))
                changed['surname'] = data[key]
            elif key == 'email':
                cursor.execute("""UPDATE user_data SET email = %s WHERE id = %s;""", (data[key], id))
                changed['email'] = data[key]
            elif key == 'role':
                cursor.execute("""UPDATE user_data SET role = %s WHERE id = %s;""", (data[key], id))
                changed['role'] = data[key]
            elif key == 'pwd':
                byte = data['pwd'].encode('utf8')
                salt = bcrypt.gensalt()
                hash_pwd = str(bcrypt.hashpw(byte,salt))
                cursor.execute("""UPDATE user_data SET hash_pwd = %s, salt=%s WHERE id = %s;""", (hash_pwd,salt,id))
                changed['pwd_set'] = True
        
        # Insert outbox event in the same transaction
        encoded_id = cm.encode_id(id,app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
        payload = {
            "event": "UserPatched",
            "userId": encoded_id,
            "changed": changed,
            "actor": {"sub": claims.get('sub'), "role": claims.get('role')},
            "at": datetime.now(UTC).isoformat().replace('+00:00', 'Z'),
            "version": 1,
            "source": "user-service"
        }
        headers = {"contentType": "application/json"}
        insert_outbox_event(cursor,
                            aggregate_type="User",
                            aggregate_id=encoded_id,
                            event_type="UserPatched",
                            routing_key="user.updated.patch",
                            payload=payload,
                            headers=headers)

        connection.commit()
        if enqueue_wakeup:
            enqueue_wakeup()
        return "", 200
    except:
        connection.rollback()
        return "", 400
    finally:
        print("end update")
        connection_pool.putconn(connection)


def put_user(claims, frontend_id, data, connection_pool, app):
    
    id = cm.decode_frontend_id(frontend_id,app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    claims_id = cm.decode_frontend_id(claims.get('sub'),app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
    if (claims.get('role') != 'Admin') and (claims_id != id):
        return "Forbidden: insufficient role", 403

    errors: dict = util.validate_input_partial(data)
    if errors:
        return "Bad Request, invalid input", 400

    # DB: id as pk, name, surname, email
    connection = connection_pool.getconn()
    cursor = connection.cursor()
    for key in ['name','surname','email', 'role']:
        if key not in data:
            data[key] = None
    if 'pwd' not in data:
        data['hash_pwd']=None
        data['salt'] = None
    else:
        byte = data['pwd'].encode('utf8')
        salt = bcrypt.gensalt()
        hash_pwd = str(bcrypt.hashpw(byte,salt))
    try:
        cursor.execute("""UPDATE user_data SET name = %s, surname = %s, email = %s, role = %s,hash_pwd = %s,
                        salt = %s WHERE id = %s;""", (data['name'], data['surname'],data['email'],data['role'],
                                                       hash_pwd, salt, id))
        
        # Insert outbox event in the same transaction (full replacement)
        encoded_id = cm.encode_id(id,app.config['ENCODE_ID_KEY'], app.config['ENCODE_ID_IV'])
        payload = {
            "event": "UserReplaced",
            "userId": encoded_id,
            "new": {
                "name": data['name'],
                "surname": data['surname'],
                "email": data['email'],
                "role": data['role'],
                "pwd_set": bool(hash_pwd)
            },
            "actor": {"sub": claims.get('sub'), "role": claims.get('role')},
            "at": datetime.now(UTC).isoformat().replace('+00:00', 'Z'),
            "version": 1,
            "source": "user-service"
        }
        headers = {"contentType": "application/json"}
        insert_outbox_event(cursor,
                            aggregate_type="User",
                            aggregate_id=encoded_id,
                            event_type="UserReplaced",
                            routing_key="user.updated.put",
                            payload=payload,
                            headers=headers)

        connection.commit()
        if enqueue_wakeup:
            enqueue_wakeup()
        return "", 200
    except:
        connection.rollback()
        return "", 400
    finally:
        print("end put")
        connection_pool.putconn(connection)