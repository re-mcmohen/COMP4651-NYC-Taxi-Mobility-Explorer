import pytest


@pytest.fixture(scope="session")
def spark():
    from etl.run_pipeline import create_spark
    session = create_spark()
    yield session
    session.stop()


@pytest.fixture
def db():
    from taxi.db import connect
    with connect() as conn:
        try:
            yield conn
        finally:
            conn.rollback()
