from streamlit.testing.v1 import AppTest
from taxi.settings import ROOT


def test_real_dashboard_and_interactions():
    app = AppTest.from_file(str(ROOT / "app/Home.py"),default_timeout=30).run()
    assert not app.exception
    assert not app.error
    assert len(app.metric)>=4
    assert app.metric[0].value not in ("0","—")
    place = next(x for x in app.selectbox if x.label=="Place")
    place.select("JFK Airport").run()
    assert not app.exception and not app.error
    first_zone = next(x for x in app.selectbox if x.label=="First zone")
    first_zone.select(132).run()
    assert not app.exception
