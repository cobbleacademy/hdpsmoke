"""
The demo in jobs/demo: the 20 rows are safe to show, every profile runs on them, and the
output printed in its README and in java/docs/DEID_GUIDE.md is what the code gives.
"""

import datetime as dt
import importlib.util
import re

import pytest
from conftest import REPO

from hsm_databricks_udf.deid import keys, methods
from hsm_databricks_udf.deid.methods import FieldOptions
from hsm_databricks_udf.deid.profile import Method, parse_yaml

DEMO = REPO / "hsm-databricks-udf" / "jobs" / "demo"
_spec = importlib.util.spec_from_file_location("deid_demo_preview", DEMO / "preview.py")
preview = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(preview)

AS_OF = dt.date(2026, 12, 22)           # the day the ages in the table were worked out
PROFILES = sorted(DEMO.glob("*.yml")) + sorted(preview.SAMPLES.glob("*.yml"))


def clock():
    return dt.datetime(2026, 12, 22, tzinfo=dt.timezone.utc)


def run(name):
    header, rows = preview.run(DEMO / name, clock)
    return [dict(zip(header, r)) for r in rows]


def luhn_ok(number):
    digits = [int(c) for c in number if c.isdigit()][::-1]
    return sum(d if i % 2 == 0 else sum(divmod(d * 2, 10)) for i, d in enumerate(digits)) % 10 == 0


def test_the_rows_cant_belong_to_a_real_person():
    rows = preview.demo_rows()
    assert [r["id"] for r in rows] == [str(i) for i in range(1, 21)]
    for r in rows[:-1]:
        assert r["ssn"][:3] in ("000", "666"), r["id"]
        assert r["email"].lower().endswith("@example.com"), r["id"]
        assert re.search(r"555-01\d\d$", r["phone"]), r["id"]
        assert r["card_number"].startswith("9999") and not luhn_ok(r["card_number"]), r["id"]
        born = dt.date.fromisoformat(r["dob"])
        assert int(r["age"]) == AS_OF.year - born.year - ((AS_OF.month, AS_OF.day) < (born.month, born.day)), r["id"]


@pytest.mark.parametrize("path", PROFILES, ids=lambda p: p.stem)
def test_every_profile_runs_and_exports_no_pin(path):
    header, rows = preview.run(path, clock)
    assert len(rows) == 20
    assert not any("pin" in h for h in header)


def test_the_demo_uses_every_method():
    used = {f.method for p in DEMO.glob("*.yml") for f in parse_yaml(p.read_bytes()).fields}
    assert used == set(Method)


def test_one_member_gets_one_token_and_can_be_reversed():
    rows = run("b-token-key.yml")
    for column, distinct in (("member_id", 16), ("email", 15)):      # row 20 has no email
        assert len({r[column] for r in rows[:3]}) == 1, column
        assert len({r[column] for r in rows if r[column]}) == distinct, column
    digits = {re.sub(r"\D", "", r["ssn"]) for r in rows[:3]}
    assert len(digits) == 1
    siv = methods.SivTransform.create(
        FieldOptions({}), keys.hkdf_sha256(preview.KEY, None, keys.SIV_LABEL.encode(), keys.SIV_KEY_LENGTH), "member")
    fpe = methods.FpeTransform.create(
        FieldOptions({}), keys.hkdf_sha256(preview.KEY, None, keys.FPE_LABEL.encode(), 32), "ssn")
    assert siv.reverse(rows[0]["member_id"]) == "M1234567"
    assert fpe.reverse(rows[0]["ssn"]) == "000-12-3456"


def test_surrogates_follow_the_member_and_the_card():
    rows = run("c-surrogate.yml")
    assert len({r["member_ref"] for r in rows[:3]}) == 1
    assert len({r["card_ref"] for r in rows[:3]}) == 3
    assert not {"first_name", "last_name", "ssn", "email", "phone"} & set(rows[0])


@pytest.mark.parametrize("name", ["a-no-keys.yml", "b-token-key.yml"])
def test_the_readme_shows_the_real_output(name):
    readme = (DEMO / "README.md").read_text(encoding="utf-8")
    header, rows = preview.run(DEMO / name, clock)
    lines = preview.table(header, rows).splitlines()
    assert lines[0] in readme
    shown = [line for line in lines[2:] if line in readme]
    assert len(shown) >= 5


def test_the_guide_shows_the_real_output():
    guide = (REPO / "java" / "docs" / "DEID_GUIDE.md").read_text(encoding="utf-8")
    source, a, b = preview.demo_rows()[0], run("a-no-keys.yml")[0], run("b-token-key.yml")[0]
    for out, columns in ((a, ["first_name", "dob", "zip", "amount"]), (b, ["member_id", "email", "ssn"])):
        for c in columns:
            assert re.search(r"\| `" + re.escape(source[c]) + r"` \| `" + re.escape(out[c]) + r"` \|", guide), c


def test_the_guide_profile_is_valid():
    from hsm_databricks_udf.deid.validator import problems
    guide = (REPO / "java" / "docs" / "DEID_GUIDE.md").read_text(encoding="utf-8")
    text = guide.split("```yaml\n")[1].split("```")[0]
    assert problems(parse_yaml(text), list(preview.demo_rows()[0])) == []
