# outbox_publisher.py
import os
import json
import time
import threading
import atexit
import dotenv
import signal  # [UPDATED] (optional: for future enhancements)

import pika

# Adjust the relative import to your actual package structure
from ..utilities import db_connection_factory as db_factory

# === Postgres connection pool (your pattern) ===
connection_pool = None  # db_factory.get_user_connection_pool()

# === RabbitMQ config ===
if (not os.getenv('AMQP_URL')) or (not os.getenv('RMQ_EXCHANGE')) or (not os.getenv('OUTBOX_BATCH')) or (not os.getenv('OUTBOX_POLL_MS')):
    dotenv.load_dotenv('./UserManagement/.env')
AMQP_URL   = os.getenv("AMQP_URL", "amqp://guest:guest@localhost:5672/")
EXCHANGE   = os.getenv("RMQ_EXCHANGE", "user.events")   # durable topic exchange
BATCH_SIZE = int(os.getenv("OUTBOX_BATCH", "100"))
POLL_MS    = int(os.getenv("OUTBOX_POLL_MS", "500"))

# Wake-up mechanism to drain immediately after API commits an outbox row
_wakeup = threading.Event()

# Keep RMQ objects for graceful shutdown
_rmq_connection = None
_rmq_channel = None

# [UPDATED] Add cooperative shutdown primitives
_stop_event = threading.Event()
_publisher_thread = None


def enqueue_wakeup():
    """Optionally call this from your request handler after a successful commit."""
    _wakeup.set()


# [UPDATED] expose a clean stop function
def stop_outbox_publisher(timeout: float = 5.0):
    """Signal the publisher thread to stop and wait for it."""
    global _publisher_thread
    _stop_event.set()
    _wakeup.set()  # wake the loop so it can exit promptly
    if _publisher_thread and _publisher_thread.is_alive():
        _publisher_thread.join(timeout=timeout)


@atexit.register
def _shutdown():
    """Close RMQ channel/connection and the Postgres pool on process exit."""
    # [UPDATED] Stop the thread first to avoid races while closing resources
    try:
        stop_outbox_publisher(timeout=5.0)
    except Exception:
        pass

    try:
        if _rmq_channel and not _rmq_channel.is_closed:
            _rmq_channel.close()
    except Exception:
        pass
    try:
        if _rmq_connection and not _rmq_connection.is_closed:
            _rmq_connection.close()
    except Exception:
        pass
    try:
        if connection_pool:
            connection_pool.closeall()
    except Exception:
        pass


def _connect_rmq():
    """Create a long-lived RMQ connection with healthy defaults."""
    params = pika.URLParameters(AMQP_URL)
    params.heartbeat = 30
    params.blocked_connection_timeout = 60
    params.connection_attempts = 10
    params.retry_delay = 5
    return pika.BlockingConnection(params)


def _ensure_exchange(channel):
    """Idempotent declare of a durable topic exchange."""
    channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)


def _publisher_loop():
    """Main loop: keep RMQ up, drain outbox in batches using the pool per cycle."""
    global _rmq_connection, _rmq_channel

    # [UPDATED] loop cooperatively while not stopping
    while not _stop_event.is_set():
        try:
            # Ensure RMQ connection/channel
            if _rmq_connection is None or _rmq_connection.is_closed:
                _rmq_connection = _connect_rmq()
            if _rmq_channel is None or _rmq_channel.is_closed:
                _rmq_channel = _rmq_connection.channel()
                _ensure_exchange(_rmq_channel)
                # Enable publisher confirms (BlockingChannel API)
                _rmq_channel.confirm_delivery()

            drained = _drain_batch(_rmq_channel)
            if drained == 0:
                # Sleep briefly; wake early if API nudges us or stop requested
                _wakeup.wait(timeout=POLL_MS / 1000.0)
                _wakeup.clear()

        except Exception as e:
            print(f"[outbox] publisher loop error: {e}; retrying in 2s")
            # [UPDATED] if stopping, break quickly
            if _stop_event.is_set():
                break
            time.sleep(2)
            try:
                if _rmq_channel and not _rmq_channel.is_closed:
                    _rmq_channel.close()
            except Exception:
                pass
            try:
                if _rmq_connection and not _rmq_connection.is_closed:
                    _rmq_connection.close()
            except Exception:
                pass
            _rmq_channel = None
            _rmq_connection = None

    # [UPDATED] Cleanup on exit path of loop (optional — atexit will also run)
    try:
        if _rmq_channel and not _rmq_channel.is_closed:
            _rmq_channel.close()
    except Exception:
        pass
    try:
        if _rmq_connection and not _rmq_connection.is_closed:
            _rmq_connection.close()
    except Exception:
        pass
    _rmq_channel = None
    _rmq_connection = None


def _drain_batch(channel) -> int:  # [UPDATED] fixed "-> int" type hint (was HTML-escaped)
    """
    Acquire a PG connection from your pool, lock a batch of rows (SKIP LOCKED),
    publish with confirms, mark as sent, commit, and return the drained count.
    """
    drained = 0
    conn = None
    cur = None

    try:
        conn = connection_pool.getconn()
        # Turn off autocommit to control transaction boundaries
        conn.autocommit = False
        cur = conn.cursor()

        cur.execute("""
            SELECT id, routing_key, payload
              FROM outbox_events
             WHERE published = FALSE
             ORDER BY created_at
             LIMIT %s
             FOR UPDATE SKIP LOCKED
        """, (BATCH_SIZE,))
        rows = cur.fetchall()

        for (evt_id, routing_key, payload_json) in rows:
            try:
                # payload_json may come as dict (jsonb) or string, normalize to bytes
                if isinstance(payload_json, dict):
                    body_bytes = json.dumps(payload_json).encode("utf-8")
                elif isinstance(payload_json, str):
                    body_bytes = payload_json.encode("utf-8")
                else:
                    # Fallback: try to serialize
                    body_bytes = json.dumps(payload_json).encode("utf-8")

                props = pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,       # persistent message (stored to disk)
                    message_id=str(evt_id),
                    timestamp=int(time.time())
                )

                # Publish with confirms + mandatory to catch unroutable messages
                channel.basic_publish(
                    exchange=EXCHANGE,
                    routing_key=routing_key,
                    body=body_bytes,
                    properties=props,
                    mandatory=True
                )

                # Mark as sent only after confirm
                cur.execute("""
                    UPDATE outbox_events
                       SET published    = TRUE,
                           published_at = NOW(),
                           attempt_count = attempt_count + 1,
                           last_error   = NULL
                     WHERE id = %s
                """, (str(evt_id),))
                drained += 1

            except Exception as pub_exc:
                # Capture error and leave as unpublished for later retry
                cur.execute("""
                    UPDATE outbox_events
                       SET attempt_count = attempt_count + 1,
                           last_error   = %s
                     WHERE id = %s
                """, (str(pub_exc), str(evt_id)))

        conn.commit()
        return drained

    except Exception as e:
        if conn:
            try:
                conn.rollback()
            except Exception:
                pass
        print(f"[outbox] drain batch error: {e}")
        return drained

    finally:
        try:
            if cur:
                cur.close()
        except Exception:
            pass
        try:
            if conn:
                connection_pool.putconn(conn)
        except Exception:
            pass


def start_outbox_publisher():
    """
    Start one background publisher thread per process.
    Call this once during Flask app startup (after config is loaded).
    """
    global connection_pool, _publisher_thread  # [UPDATED]
    if connection_pool is None:
        connection_pool = db_factory.get_user_connection_pool()

    # [UPDATED] Avoid duplicate threads
    if _publisher_thread and _publisher_thread.is_alive():
        return

    # [UPDATED] Use NON-daemon and cooperative stop
    _publisher_thread = threading.Thread(
        target=_publisher_loop,
        name="outbox-publisher",
        daemon=False
    )
    _publisher_thread.start()


if __name__ == '__main__':
    # [UPDATED] Allow running from main: start and keep the process alive
    start_outbox_publisher()
    try:
        # Keep main thread alive; Ctrl+C will stop gracefully
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        pass
    finally:
        stop_outbox_publisher()


# # outbox_publisher.py
# import os
# import json
# import time
# import threading
# import atexit
# import dotenv

# import pika

# # Adjust the relative import to your actual package structure
# from ..utilities import db_connection_factory as db_factory

# # === Postgres connection pool (your pattern) ===
# connection_pool = None # db_factory.get_user_connection_pool()

# # === RabbitMQ config ===
# if (not os.getenv('AMQP_URL')) or (not os.getenv('RMQ_EXCHANGE')) or (not os.getenv('OUTBOX_BATCH')) or (not os.getenv('OUTBOX_POLL_MS')):
#     dotenv.load_dotenv('./UserManagement/.env')
# AMQP_URL   = os.getenv("AMQP_URL", "amqp://guest:guest@localhost:5672/")
# EXCHANGE   = os.getenv("RMQ_EXCHANGE", "user.events")   # durable topic exchange
# BATCH_SIZE = int(os.getenv("OUTBOX_BATCH", "100"))
# POLL_MS    = int(os.getenv("OUTBOX_POLL_MS", "500"))

# # Wake-up mechanism to drain immediately after API commits an outbox row
# _wakeup = threading.Event()

# # Keep RMQ objects for graceful shutdown
# _rmq_connection = None
# _rmq_channel = None


# def enqueue_wakeup():
#     """Optionally call this from your request handler after a successful commit."""
#     _wakeup.set()


# @atexit.register
# def _shutdown():
#     """Close RMQ channel/connection and the Postgres pool on process exit."""
#     try:
#         if _rmq_channel and not _rmq_channel.is_closed:
#             _rmq_channel.close()
#     except Exception:
#         pass
#     try:
#         if _rmq_connection and not _rmq_connection.is_closed:
#             _rmq_connection.close()
#     except Exception:
#         pass
#     try:
#         if connection_pool:
#             connection_pool.closeall()
#     except Exception:
#         pass


# def _connect_rmq():
#     """Create a long-lived RMQ connection with healthy defaults."""
#     params = pika.URLParameters(AMQP_URL)
#     params.heartbeat = 30
#     params.blocked_connection_timeout = 60
#     params.connection_attempts = 10
#     params.retry_delay = 5
#     return pika.BlockingConnection(params)


# def _ensure_exchange(channel):
#     """Idempotent declare of a durable topic exchange."""
#     channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)


# def _publisher_loop():
#     """Main loop: keep RMQ up, drain outbox in batches using the pool per cycle."""
#     global _rmq_connection, _rmq_channel

#     while True:
#         try:
#             # Ensure RMQ connection/channel
#             if _rmq_connection is None or _rmq_connection.is_closed:
#                 _rmq_connection = _connect_rmq()
#             if _rmq_channel is None or _rmq_channel.is_closed:
#                 _rmq_channel = _rmq_connection.channel()
#                 _ensure_exchange(_rmq_channel)
#                 # Enable publisher confirms (BlockingChannel API)
#                 _rmq_channel.confirm_delivery()

#             drained = _drain_batch(_rmq_channel)
#             if drained == 0:
#                 # Sleep briefly; wake early if API nudges us
#                 _wakeup.wait(timeout=POLL_MS / 1000.0)
#                 _wakeup.clear()

#         except Exception as e:
#             print(f"[outbox] publisher loop error: {e}; retrying in 2s")
#             time.sleep(2)
#             try:
#                 if _rmq_channel and not _rmq_channel.is_closed:
#                     _rmq_channel.close()
#             except Exception:
#                 pass
#             try:
#                 if _rmq_connection and not _rmq_connection.is_closed:
#                     _rmq_connection.close()
#             except Exception:
#                 pass
#             _rmq_channel = None
#             _rmq_connection = None


# def _drain_batch(channel) -> int:
#     """
#     Acquire a PG connection from your pool, lock a batch of rows (SKIP LOCKED),
#     publish with confirms, mark as sent, commit, and return the drained count.
#     """
#     drained = 0
#     conn = None
#     cur = None

#     try:
#         conn = connection_pool.getconn()
#         # Turn off autocommit to control transaction boundaries
#         conn.autocommit = False
#         cur = conn.cursor()

#         cur.execute("""
#             SELECT id, routing_key, payload
#               FROM outbox_events
#              WHERE published = FALSE
#              ORDER BY created_at
#              LIMIT %s
#              FOR UPDATE SKIP LOCKED
#         """, (BATCH_SIZE,))
#         rows = cur.fetchall()

#         for (evt_id, routing_key, payload_json) in rows:
#             try:
#                 # payload_json may come as dict (jsonb) or string, normalize to bytes
#                 if isinstance(payload_json, dict):
#                     body_bytes = json.dumps(payload_json).encode("utf-8")
#                 elif isinstance(payload_json, str):
#                     body_bytes = payload_json.encode("utf-8")
#                 else:
#                     # Fallback: try to serialize
#                     body_bytes = json.dumps(payload_json).encode("utf-8")

#                 props = pika.BasicProperties(
#                     content_type="application/json",
#                     delivery_mode=2,       # persistent message (stored to disk)
#                     message_id=str(evt_id),
#                     timestamp=int(time.time())
#                 )

#                 # Publish with confirms + mandatory to catch unroutable messages
#                 channel.basic_publish(
#                     exchange=EXCHANGE,
#                     routing_key=routing_key,
#                     body=body_bytes,
#                     properties=props,
#                     mandatory=True
#                 )

#                 # Mark as sent only after confirm
#                 cur.execute("""
#                     UPDATE outbox_events
#                        SET published    = TRUE,
#                            published_at = NOW(),
#                            attempt_count = attempt_count + 1,
#                            last_error   = NULL
#                      WHERE id = %s
#                 """, (str(evt_id),))
#                 drained += 1

#             except Exception as pub_exc:
#                 # Capture error and leave as unpublished for later retry
#                 cur.execute("""
#                     UPDATE outbox_events
#                        SET attempt_count = attempt_count + 1,
#                            last_error   = %s
#                      WHERE id = %s
#                 """, (str(pub_exc), str(evt_id)))

#         conn.commit()
#         return drained

#     except Exception as e:
#         if conn:
#             try:
#                 conn.rollback()
#             except Exception:
#                 pass
#         print(f"[outbox] drain batch error: {e}")
#         return drained

#     finally:
#         try:
#             if cur:
#                 cur.close()
#         except Exception:
#             pass
#         try:
#             if conn:
#                 connection_pool.putconn(conn)
#         except Exception:
#             pass


# def start_outbox_publisher():
#     """
#     Start one background publisher thread per process.
#     Call this once during Flask app startup (after config is loaded).
#     """
#     global connection_pool
#     if connection_pool is None:
#         connection_pool = db_factory.get_user_connection_pool()

#     t = threading.Thread(target=_publisher_loop, name="outbox-publisher", daemon=True)
#     t.start()

# if __name__ == '__main__':
#     start_outbox_publisher()