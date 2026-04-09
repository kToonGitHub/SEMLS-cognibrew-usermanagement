# outbox.py
import uuid
from datetime import datetime

# payload example
# {
#   "event": "UserPatched",
#   "userId": 123,
#   "changed": { "name": "Jane", "email": "jane@example.com" },
#   "actor": { "sub": "42", "role": "Admin" },
#   "at": "2025-10-13T03:26:00Z",
#   "version": 1,
#   "source": "user-service"
# }

def insert_outbox_event(cursor, *,
                        aggregate_type: str,
                        aggregate_id: str,
                        event_type: str,
                        routing_key: str,
                        payload: dict,
                        headers: dict | None = None) -> str:
    """
    Insert an outbox row using the *same cursor/transaction* as your business update.
    Returns the event UUID (string).
    """
    event_id = str(uuid.uuid4())
    cursor.execute("""
        INSERT INTO outbox_events (id, aggregate_type, aggregate_id,
                                   event_type, routing_key, payload, headers)
        VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)
    """, (event_id, aggregate_type, aggregate_id, event_type, routing_key,
          __import__("json").dumps(payload),
          None if headers is None else __import__("json").dumps(headers)))
    return event_id