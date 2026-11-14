from contextlib import contextmanager
import psycopg
from psycopg.rows import dict_row
from taxi.settings import ROOT, db_options


@contextmanager
def connect(**kwargs):
    with psycopg.connect(**(db_options() | kwargs), row_factory=dict_row) as conn:
        yield conn


def initialize():
    with connect() as conn:
        conn.execute((ROOT / "db/init/001_schema.sql").read_text(encoding="utf-8"))
