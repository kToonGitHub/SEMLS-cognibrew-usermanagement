#!/usr/bin/env python3
"""
Publish a 'republish user snapshot' command to RabbitMQ.

Usage:
  python republish_user.py --user-id 123 --reason "manual refresh" --fields name,email,role
  python.exe republish_user_tester.py --user-id XwwLglNbyiyGxJJg9ucc1w --reason "manual refresh" --fields name,surname,email,role
  # or just:
  python republish_user.py -u 123

Environment variables:
  AMQP_URL               (default: amqp://guest:guest@localhost:5672/%2F)
  COMMANDS_EXCHANGE      (default: user.commands)
  COMMANDS_ROUTING_KEY   (default: user.republish)
"""

import os
import json
import sys
import argparse
from datetime import datetime, UTC

import pika
from pika.exceptions import UnroutableError

DEFAULT_AMQP_URL = os.getenv("AMQP_URL", "amqp://guest:guest@localhost:5672/")
DEFAULT_EXCHANGE = os.getenv("COMMANDS_EXCHANGE", "user.commands")
DEFAULT_RK       = os.getenv("REPUBLISH_RK", "user.republish")


def connect_rmq(amqp_url: str) -> pika.BlockingConnection:
    params = pika.URLParameters(amqp_url)
    params.heartbeat = 30
    params.blocked_connection_timeout = 60
    params.connection_attempts = 10
    params.retry_delay = 5
    return pika.BlockingConnection(params)


def ensure_exchange(channel: pika.channel.Channel, exchange: str):
    # Durable topic exchange; safe to (re)declare
    channel.exchange_declare(exchange=exchange, exchange_type="topic", durable=True)


def publish_command(user_id: str,
                    reason: str | None,
                    fields: list[str] | None,
                    amqp_url: str = DEFAULT_AMQP_URL,
                    exchange: str = DEFAULT_EXCHANGE,
                    routing_key: str = DEFAULT_RK):
    conn = channel = None
    try:
        conn = connect_rmq(amqp_url)
        channel = conn.channel()
        ensure_exchange(channel, exchange)

        # Turn on publisher confirms (BlockingChannel API)
        channel.confirm_delivery()

        payload = {
            "userId": user_id,
            "reason": reason,
            "fields": fields if fields else None,
            "at": datetime.now(UTC).isoformat().replace("+00:00","Z"),
            "source": "republish-test-command"
        }

        props = pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2  # persistent
        )
        
        body = json.dumps(payload).encode("utf-8")

        # mandatory=True -> raise UnroutableError if no queue is bound for this rk
        channel.basic_publish(
            exchange=exchange,
            routing_key=routing_key,
            body=body,
            properties=props,
            mandatory=True
        )

        print(f"✅ Published republish command for userId={user_id} "
              f"to exchange='{exchange}', rk='{routing_key}'")

    except UnroutableError:
        print("❌ Publish failed: message was UNROUTABLE "
              "(check exchange/queue binding and that your consumer is running).",
              file=sys.stderr)
        sys.exit(2)
    except Exception as e:
        print(f"❌ Publish failed: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        try:
            if channel and not channel.is_closed:
                channel.close()
        except Exception:
            pass
        try:
            if conn and not conn.is_closed:
                conn.close()
        except Exception:
            pass


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Send a 'user.republish' command")
    p.add_argument("-u", "--user-id", type=str, required=True, help="User ID (str) to republish")
    p.add_argument("-r", "--reason", type=str, default=None, help="Optional reason note")
    p.add_argument("-f", "--fields", type=str, default=None,
                   help="Optional comma-separated field list (e.g. name,email,role)")
    p.add_argument("--amqp-url", type=str, default=DEFAULT_AMQP_URL, help="AMQP URL")
    p.add_argument("--exchange", type=str, default=DEFAULT_EXCHANGE, help="Commands exchange")
    p.add_argument("--routing-key", type=str, default=DEFAULT_RK, help="Routing key")
    return p.parse_args(argv)


def main():
    args = parse_args()
    fields = None
    if args.fields:
        fields = [f.strip() for f in args.fields.split(",") if f.strip()]

    publish_command(
        user_id=args.user_id,
        reason=args.reason,
        fields=fields,
        amqp_url=args.amqp_url,
        exchange=args.exchange,
        routing_key=args.routing_key
    )


if __name__ == "__main__":
    main()