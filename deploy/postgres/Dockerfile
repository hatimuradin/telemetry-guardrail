FROM postgres:latest

# Copy initialization SQL files
COPY initdb.sql /docker-entrypoint-initdb.d/

# Optional: additional OS packages, tools, psql scripts, etc.
# RUN apt-get update && apt-get install -y ...

