"""Picks the storage from the variables: MONGODB_URL (or a mongodb:// DATABASE_URL), else PostgreSQL."""
import config

if config.MONGODB_URL:
    from db_mongo import *          # noqa: F401,F403
else:
    from db_postgres import *       # noqa: F401,F403
