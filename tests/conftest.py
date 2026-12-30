from contextlib import closing

import psycopg2
import pytest


@pytest.fixture
def db():
    # Never commit test edits to the running project.
    with closing(psycopg2.connect("")) as conn:
        try:
            yield conn
        finally:
            conn.rollback()
