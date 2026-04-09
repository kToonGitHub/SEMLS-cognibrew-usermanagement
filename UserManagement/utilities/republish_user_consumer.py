# republish_user_consumer.py
import os, json, atexit, threading, time  # [UPDATED] added time
from datetime import datetime, UTC
from .outbox import insert_outbox_event
import dotenv
import pika
from ..utilities import cryrpographic_manager as cm

# Use the same factory as your app and outbox_publisher
from ..utilities import db_connection_factory as db_factory

# If this consumer and the outbox publisher run in the same process,
# we can nudge the publisher to drain after we insert the outbox row.
try:
    from .outbox_publisher import enqueue_wakeup
except Exception:
    enqueue_wakeup = None

# ---------- Global pool (same pattern as outbox_publisher) ----------
connection_pool = None

def _ensure_pool():
    global connection_pool
    if connection_pool is None:
        connection_pool = db_factory.get_user_connection_pool()

# [UPDATED] cooperative shutdown & thread references
_stop_event = threading.Event()
_consumer_thread = None
_rmq_connection = None
_rmq_channel = None


@atexit.register
def _close_pool_on_exit():
    # [UPDATED] stop consumer before closing pool
    try:
        stop_republish_consumer(timeout=5.0)  # no-op if not started
    except Exception:
        pass
    try:
        if connection_pool:
            connection_pool.closeall()
    except Exception:
        pass

# ---------- Config ----------
if (not os.getenv('AMQP_URL')) or (not os.getenv('COMMANDS_EXCHANGE')) or (not os.getenv('REPUBLISH_RK')) or (not os.getenv('REPUBLISH_Q')):
    dotenv.load_dotenv('./UserManagement/.env')
AMQP_URL = os.getenv("AMQP_URL", "amqp://guest:guest@localhost:5672/")
CMD_EX   = os.getenv("COMMANDS_EXCHANGE", "user.commands")        # topic
CMD_RK   = os.getenv("REPUBLISH_RK", "user.republish")            # command routing key
CMD_Q    = os.getenv("REPUBLISH_Q", "user.republish.q")           # durable quorum queue
PREFETCH = int(os.getenv("PREFETCH", "16"))
ENCODE_ID_KEY = os.getenv('ENCODE_ID_KEY','DEFAULT-KEY').zfill(32).encode('utf-8')[:32]
ENCODE_ID_IV  = os.getenv('ENCODE_ID_IV','DEFAULT-IV').zfill(16).encode('utf-8')[:16]

# ---------- DB helpers using the global pool ----------
def _fetch_user_snapshot(user_id: int, fields=None):
    allowed = ["id","name","surname","email","role","created_at","updated_at"]
    cols = fields if fields else ["id","name","surname","email","role"]
    cols = [c for c in cols if c in allowed] or ["id","name","surname","email","role"]

    conn = cur = None
    try:
        conn = connection_pool.getconn()
        cur  = conn.cursor()
        sql  = f"SELECT {', '.join(cols)} FROM user_data WHERE id = %s"
        cur.execute(sql, (user_id,))
        row = cur.fetchone()
        return None if not row else dict(zip(cols, row))
    finally:
        try:
            if cur: cur.close()
        except Exception:
            pass
        try:
            if conn: connection_pool.putconn(conn)
        except Exception:
            pass


def _insert_outbox(aggregate_id: str, payload: dict,
                   event_type="UserSnapshot", routing_key="user.snapshot.republish"):
    """
    Use the shared helper from outbox.py to insert the outbox row
    in a local transaction (commit on success; rollback on failure).
    """
    conn = cur = None
    try:
        conn = connection_pool.getconn()
        conn.autocommit = False
        cur = conn.cursor()

        # headers are optional; keep consistent with your publisher
        headers = {"contentType": "application/json"}

        # call your helper (it returns the new event_id)
        _ = insert_outbox_event(
            cur,
            aggregate_type="User",
            aggregate_id=aggregate_id,
            event_type=event_type,
            routing_key=routing_key,
            payload=payload,
            headers=headers,
        )

        conn.commit()
    except Exception:
        if conn:
            try: conn.rollback()
            except Exception: pass
        raise
    finally:
        try:
            if cur: cur.close()
        except Exception: pass
        try:
            if conn: connection_pool.putconn(conn)
        except Exception: pass


# ---------- RabbitMQ per-thread connection ----------
def _connect_rmq():
    params = pika.URLParameters(AMQP_URL)
    params.heartbeat = 30
    params.blocked_connection_timeout = 60
    params.connection_attempts = 10
    params.retry_delay = 5
    return pika.BlockingConnection(params)

def _ensure_topology(ch):
    # Durable topic exchange + durable quorum queue
    ch.exchange_declare(exchange=CMD_EX, exchange_type="topic", durable=True)
    ch.queue_declare(queue=CMD_Q, durable=True, arguments={'x-queue-type': 'quorum'})
    ch.queue_bind(queue=CMD_Q, exchange=CMD_EX, routing_key=CMD_RK)
    ch.basic_qos(prefetch_count=PREFETCH)

# ---------- Consumer callback ----------
def _on_message(ch: pika.channel.Channel, method, props, body: bytes):
    # Parse command: must have { "userId": <int>, ... }
    try:
        cmd = json.loads(body.decode("utf-8"))
        user_id = cmd.get("userId")
        fields  = cmd.get("fields")  # optional list of columns
        reason  = cmd.get("reason")
        if not user_id:
            raise ValueError("missing userId")
    except Exception:
        # Bad command -> DLQ by nack (requires DLX policy) or drop
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    try:
        user_id_decoded = cm.decode_frontend_id(user_id, ENCODE_ID_KEY, ENCODE_ID_IV)
        user_id         = cm.encode_id(user_id_decoded, ENCODE_ID_KEY, ENCODE_ID_IV)

        # Build snapshot (or notFound)
        snapshot = _fetch_user_snapshot(user_id_decoded, fields=fields)
        if snapshot is None:
            snapshot = {"notFound": True, "userId": user_id}
        if "id" in snapshot:
            user_id = cm.encode_id(int(snapshot.get('id', '0')), ENCODE_ID_KEY, ENCODE_ID_IV)
            snapshot['id'] = user_id

        payload = {
            "event": "UserSnapshot",
            "user": snapshot,
            "republish": True,
            "reason": reason,
            "at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "source": "user-republish-consumer"
        }

        _insert_outbox(aggregate_id=str(user_id), payload=payload)
        ch.basic_ack(delivery_tag=method.delivery_tag)

        # Wake the outbox publisher (same process only)
        if enqueue_wakeup:
            enqueue_wakeup()

    except Exception as e:
        # Transient error? requeue=True; poison? requeue=False
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

# ---------- Thread entry ----------
def _run_consumer_thread():
    global _rmq_connection, _rmq_channel  # [UPDATED]
    _ensure_pool()  # create the global pool in THIS thread/post-fork

    # [UPDATED] robust loop with reconnects and cooperative stop
    while not _stop_event.is_set():
        conn = ch = None
        try:
            conn = _connect_rmq()
            ch = conn.channel()
            _ensure_topology(ch)
            ch.basic_consume(queue=CMD_Q, on_message_callback=_on_message, auto_ack=False)

            _rmq_connection = conn
            _rmq_channel = ch

            print(f"[republish] listening on {CMD_Q} (rk={CMD_RK})")
            # Blocks until stop_consuming() is called or connection closes
            ch.start_consuming()

        except Exception as e:
            if _stop_event.is_set():
                break
            print(f"[republish] consumer error: {e}; reconnecting in 2s")
            time.sleep(2)

        finally:
            # Close channel/connection if open
            try:
                if ch and not ch.is_closed:
                    try:
                        ch.stop_consuming()  # idempotent / best-effort
                    except Exception:
                        pass
                    ch.close()
            except Exception:
                pass
            try:
                if conn and not conn.is_closed:
                    conn.close()
            except Exception:
                pass

            if _stop_event.is_set():
                break

    # [UPDATED] clear globals on exit
    _rmq_channel = None
    _rmq_connection = None

# [UPDATED] public stop API
def stop_republish_consumer(timeout: float = 5.0):
    """Signal the consumer to stop and wait for thread join."""
    global _consumer_thread, _rmq_channel
    _stop_event.set()
    # Ask pika to break out of start_consuming()
    try:
        if _rmq_channel and _rmq_channel.is_open:
            _rmq_channel.stop_consuming()
    except Exception:
        pass
    if _consumer_thread and _consumer_thread.is_alive():
        _consumer_thread.join(timeout=timeout)

def start_republish_consumer():
    global _consumer_thread  # [UPDATED]
    # [UPDATED] ensure we don't start twice
    if _consumer_thread and _consumer_thread.is_alive():
        return
    # [UPDATED] reset stop flag in case of restart
    _stop_event.clear()
    _consumer_thread = threading.Thread(
        target=_run_consumer_thread,
        name="republish-consumer",
        daemon=False  # keep process alive; allows graceful shutdown
    )
    _consumer_thread.start()

if __name__ == '__main__':
    # [UPDATED] run from main and keep alive; Ctrl+C to stop gracefully
    start_republish_consumer()
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        pass
    finally:
        stop_republish_consumer()


# # republish_user_consumer.py
# import os, json, atexit, threading
# from datetime import datetime, UTC
# from .outbox import insert_outbox_event
# import dotenv
# import pika
# from ..utilities import cryrpographic_manager as cm

# # Use the same factory as your app and outbox_publisher
# from ..utilities import db_connection_factory as db_factory

# # If this consumer and the outbox publisher run in the same process,
# # we can nudge the publisher to drain after we insert the outbox row.
# try:
#     from .outbox_publisher import enqueue_wakeup
# except Exception:
#     enqueue_wakeup = None

# # ---------- Global pool (same pattern as outbox_publisher) ----------
# connection_pool = None

# def _ensure_pool():
#     global connection_pool
#     if connection_pool is None:
#         connection_pool = db_factory.get_user_connection_pool()

# @atexit.register
# def _close_pool_on_exit():
#     try:
#         if connection_pool:
#             connection_pool.closeall()
#     except Exception:
#         pass

# # ---------- Config ----------
# if (not os.getenv('AMQP_URL')) or (not os.getenv('COMMANDS_EXCHANGE')) or (not os.getenv('REPUBLISH_RK')) or (not os.getenv('REPUBLISH_Q')):
#     dotenv.load_dotenv('./UserManagement/.env')
# AMQP_URL = os.getenv("AMQP_URL", "amqp://guest:guest@localhost:5672/")
# CMD_EX   = os.getenv("COMMANDS_EXCHANGE", "user.commands")        # topic
# CMD_RK   = os.getenv("REPUBLISH_RK", "user.republish")            # command routing key
# CMD_Q    = os.getenv("REPUBLISH_Q", "user.republish.q")           # durable quorum queue
# PREFETCH = int(os.getenv("PREFETCH", "16"))
# ENCODE_ID_KEY = os.getenv('ENCODE_ID_KEY','DEFAULT-KEY').zfill(32).encode('utf-8')[:32]
# ENCODE_ID_IV  = os.getenv('ENCODE_ID_IV','DEFAULT-IV').zfill(16).encode('utf-8')[:16]

# # ---------- DB helpers using the global pool ----------
# def _fetch_user_snapshot(user_id: int, fields=None):
#     allowed = ["id","name","surname","email","role","created_at","updated_at"]
#     cols = fields if fields else ["id","name","surname","email","role"]
#     cols = [c for c in cols if c in allowed] or ["id","name","surname","email","role"]

#     conn = cur = None
#     try:
#         conn = connection_pool.getconn()
#         cur  = conn.cursor()
#         sql  = f"SELECT {', '.join(cols)} FROM user_data WHERE id = %s"
#         cur.execute(sql, (user_id,))
#         row = cur.fetchone()
#         return None if not row else dict(zip(cols, row))
#     finally:
#         try:
#             if cur: cur.close()
#         except Exception:
#             pass
#         try:
#             if conn: connection_pool.putconn(conn)
#         except Exception:
#             pass


# def _insert_outbox(aggregate_id: str, payload: dict,
#                    event_type="UserSnapshot", routing_key="user.snapshot.republish"):
#     """
#     Use the shared helper from outbox.py to insert the outbox row
#     in a local transaction (commit on success; rollback on failure).
#     """
#     conn = cur = None
#     try:
#         conn = connection_pool.getconn()
#         conn.autocommit = False
#         cur = conn.cursor()

#         # headers are optional; keep consistent with your publisher
#         headers = {"contentType": "application/json"}

#         # call your helper (it returns the new event_id)
#         _ = insert_outbox_event(
#             cur,
#             aggregate_type="User",
#             aggregate_id=aggregate_id,
#             event_type=event_type,
#             routing_key=routing_key,
#             payload=payload,
#             headers=headers,
#         )

#         conn.commit()
#     except Exception:
#         if conn:
#             try: conn.rollback()
#             except Exception: pass
#         raise
#     finally:
#         try:
#             if cur: cur.close()
#         except Exception: pass
#         try:
#             if conn: connection_pool.putconn(conn)
#         except Exception: pass


# # ---------- RabbitMQ per-thread connection ----------
# def _connect_rmq():
#     params = pika.URLParameters(AMQP_URL)
#     params.heartbeat = 30
#     params.blocked_connection_timeout = 60
#     params.connection_attempts = 10
#     params.retry_delay = 5
#     return pika.BlockingConnection(params)

# def _ensure_topology(ch):
#     # Durable topic exchange + durable quorum queue
#     ch.exchange_declare(exchange=CMD_EX, exchange_type="topic", durable=True)
#     ch.queue_declare(queue=CMD_Q, durable=True, arguments={'x-queue-type': 'quorum'})
#     ch.queue_bind(queue=CMD_Q, exchange=CMD_EX, routing_key=CMD_RK)
#     ch.basic_qos(prefetch_count=PREFETCH)

# # ---------- Consumer callback ----------
# def _on_message(ch: pika.channel.Channel, method, props, body: bytes):
#     # Parse command: must have { "userId": <int>, ... }
#     try:
#         cmd = json.loads(body.decode("utf-8"))
#         user_id = cmd.get("userId")
#         fields  = cmd.get("fields")  # optional list of columns
#         reason  = cmd.get("reason")
#         if not user_id:
#             raise ValueError("missing userId")
#     except Exception:
#         # Bad command -> DLQ by nack (requires DLX policy) or drop
#         ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
#         return

#     try:
#         user_id_decoded = cm.decode_frontend_id(user_id,ENCODE_ID_KEY, ENCODE_ID_IV)
#         user_id         = cm.encode_id(user_id_decoded,ENCODE_ID_KEY, ENCODE_ID_IV)
#         # print("user_id_decoded:", user_id_decoded)
#         # print("user_id:", user_id)

#         # Build snapshot (or notFound)
#         snapshot = _fetch_user_snapshot(user_id_decoded, fields=fields)
#         if snapshot is None:
#             snapshot = {"notFound": True, "userId": user_id}
#         if "id" in snapshot:
#             user_id = cm.encode_id(int(snapshot.get('id', '0')),ENCODE_ID_KEY, ENCODE_ID_IV)
#             snapshot['id'] = user_id

#         payload = {
#             "event": "UserSnapshot",
#             "user": snapshot,
#             "republish": True,
#             "reason": reason,
#             "at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
#             "source": "user-republish-consumer"
#         }

#         _insert_outbox(aggregate_id=str(user_id), payload=payload)
#         ch.basic_ack(delivery_tag=method.delivery_tag)

#         # Wake the outbox publisher (same process only)
#         if enqueue_wakeup:
#             enqueue_wakeup()

#     except Exception as e:
#         # Transient error? requeue=True; poison? requeue=False
#         ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

# # ---------- Thread entry ----------
# def _run_consumer_thread():
#     _ensure_pool()  # create the global pool in THIS thread/post-fork
#     conn = ch = None
#     try:
#         conn = _connect_rmq()
#         ch = conn.channel()
#         _ensure_topology(ch)
#         ch.basic_consume(queue=CMD_Q, on_message_callback=_on_message, auto_ack=False)
#         print(f"[republish] listening on {CMD_Q} (rk={CMD_RK})")
#         ch.start_consuming()
#     finally:
#         try:
#             if ch and not ch.is_closed: ch.close()
#         except Exception: pass
#         try:
#             if conn and not conn.is_closed: conn.close()
#         except Exception: pass

# def start_republish_consumer():
#     t = threading.Thread(target=_run_consumer_thread,
#                          name="republish-consumer",
#                          daemon=True)
#     t.start()

# if __name__ == '__main__':
#     start_republish_consumer()