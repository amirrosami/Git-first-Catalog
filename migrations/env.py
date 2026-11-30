"""Run schema migrations on the PostgreSQL connection held by the coordinator."""

from alembic import context

context.configure(connection=context.config.attributes["connection"])
with context.begin_transaction():
    context.run_migrations()
