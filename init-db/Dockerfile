# Use a slim image with postgres-client installed
FROM postgres:16-alpine

# Copy the wait script and the SQL script into the container
COPY ./init-db/wait-and-run.sh /usr/local/bin/wait-and-run.sh
COPY ./init-db/init.sql /scripts/init.sql

# Make the script executable
RUN chmod +x /usr/local/bin/wait-and-run.sh

# The command to run when the container starts
CMD ["wait-and-run.sh"]