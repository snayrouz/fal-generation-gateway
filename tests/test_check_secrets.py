import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "check_secrets", Path(__file__).resolve().parents[1] / "scripts" / "check_secrets.py")
cs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cs)

# Fake key material is assembled at runtime so this file never contains a match.
FAKE_KEY = "fal" + "_sk_" + "ab12" * 8 + ":" + "cd34" * 8
FAKE_ANT = "sk-ant-" + "x" * 30


def test_detects_known_formats_and_env_values():
    hits = cs.scan_text("f.py", f"key = '{FAKE_KEY}'\nother = 'ok'\nx = '{FAKE_ANT}'", {})
    assert any("fal-key-sk" in h for h in hits) and any("anthropic" in h for h in hits)
    hits = cs.scan_text("f.py", "value is plainsecretvalue123", {"FAL_KEY": "plainsecretvalue123"})
    assert hits == ["f.py:1: contains the value of $FAL_KEY"]


def test_extra_env_names_are_scanned(monkeypatch):
    monkeypatch.setenv("SECRET_SCAN_EXTRA_ENV", "OTHER_SERVICE_KEY")
    monkeypatch.setenv("OTHER_SERVICE_KEY", "zzzzsecretzzzz")
    assert "OTHER_SERVICE_KEY" in cs.env_values()


def test_hit_lines_never_contain_the_secret():
    hits = cs.scan_text("f.py", f"k='{FAKE_KEY}'", {})
    assert hits and all(FAKE_KEY not in h for h in hits)


def test_clean_text_and_env_lookups_pass():
    text = 'api_key = os.environ["FAL_KEY"]\nheaders = {"Authorization": f"Key {key}"}'
    assert cs.scan_text("f.py", text, {}) == []
