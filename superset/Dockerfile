FROM apache/superset:4.1.2

USER root
# Trino SQLAlchemy dialect so Superset can talk to Trino (the Athena engine).
RUN pip install --no-cache-dir "trino[sqlalchemy]"
USER superset
