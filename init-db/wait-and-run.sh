#!/bin/bash
# Exit immediately if a command exits with a non-zero status.
set -e

# Wait for Postgres to be ready
# The -h flag specifies the host, -U the user.
# The command returns 0 if the server is ready, 1 if not, 2 if connection refused, 3 for no response.
until pg_isready -h "$POSTGRES_HOST" -U "$POSTGRES_USER" -q; do
  >&2 echo "Postgres is unavailable - sleeping"
  sleep 1
done

>&2 echo "Postgres is up - executing command"

# Run the SQL script
export PGPASSWORD="$POSTGRES_PASSWORD"
psql -h "$POSTGRES_HOST" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /scripts/init.sql
unset PGPASSWORD

>&2 echo "SQL script executed successfully"