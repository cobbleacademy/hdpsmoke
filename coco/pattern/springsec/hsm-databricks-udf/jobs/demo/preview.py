"""
Runs a profile on the 20 demo rows on this machine: no Databricks, Spark, hsm-core or
database. It uses the job's own validator and row processor; only hsm-core and the
surrogate table are stand-ins, with a fixed, public test key. Demo data only.

    cd hsm-databricks-udf
    PYTHONPATH=src python jobs/demo/preview.py jobs/demo/a-no-keys.yml
    PYTHONPATH=src python jobs/demo/preview.py --all          # the 3 demo and 4 sample profiles

Needs Python 3.10+ with pyyaml and cryptography>=42.
"""

import argparse
import datetime as dt
import re
import sys
import uuid
from pathlib import Path

from hsm_databricks_udf import dek_manager
from hsm_databricks_udf.deid import pipeline, source
from hsm_databricks_udf.deid.profile import parse_yaml
from hsm_databricks_udf.deid.validator import validate

DEMO = Path(__file__).resolve().parent
SAMPLES = DEMO.parents[2] / "java" / "hsm-bulk-client" / "config-examples" / "deid-profiles"
KEY_ID = uuid.UUID("00000000-0000-4000-8000-00000000d3e0")
KEY = bytes(range(32))                  # public test key: never use it for real data
OWNER = "demo"

# The JSON sample reads nested members; on Databricks this query gives the same columns
# from the flat table, one row per card.
JSON_SAMPLE_COLUMNS = {
    "member_id": "member_id", "name.first": "first_name", "dob": "dob", "address.zip": "zip", "email": "email",
    "cards[].card_number": "card_number", "cards[].issued": "issued_date", "cards[].amount": "amount",
    "cards[].pin": "card_pin"}

_VALUE = re.compile(r"\s*(?:(NULL)|(DATE|TIMESTAMP)?'((?:[^']|'')*)'|(-?[0-9.]+))\s*(?:,|$)")


class DemoHsm:
    """hsm-core with one key, for every purpose."""

    def unwrap_dek(self, edek_id):
        return KEY

    def encrypt(self, text):
        r = dek_manager.encrypt(text.encode("utf-8"), bytearray(KEY), OWNER)
        return dek_manager.pack_token(KEY_ID, r.iv, r.tag, r.ciphertext)

    def decrypt_to_string(self, token):
        t = dek_manager.unpack_token(token)
        return dek_manager.decrypt(t.ciphertext, t.tag, t.iv, bytearray(KEY), OWNER).decode("utf-8")


def demo_rows() -> list[dict]:
    """The rows of giftcards_demo.sql, each value as the text the job gets from Spark."""
    sql = (DEMO / "giftcards_demo.sql").read_text(encoding="utf-8")
    ddl, values = sql.split("INSERT INTO", 1)
    columns = re.findall(r"(\w+) (?:INT|STRING|DATE|DECIMAL|TIMESTAMP)\b", ddl.split("giftcards_demo (", 1)[1])
    rows = []
    for line in values.splitlines()[1:]:
        body = line.strip().rstrip(",;")
        if not body:
            continue
        found, at = [], 1
        end = len(body) - 1             # inside the row's parentheses
        while at < end:
            m = _VALUE.match(body, at, end)
            if m is None:
                raise ValueError("can't read row " + str(len(rows) + 1) + " of giftcards_demo.sql")
            null, kind, text, number = m.groups()
            v = None if null else number if text is None else text.replace("''", "'")
            found.append(source.to_java_string(v, "timestamp" if kind == "TIMESTAMP" else "plain"))
            at = m.end()
        if len(found) != len(columns):
            raise ValueError("row " + str(len(rows) + 1) + " has " + str(len(found)) + " values")
        rows.append(dict(zip(columns, found)))
    return rows


def run(profile_path, clock=lambda: dt.datetime.now(dt.timezone.utc)):
    """(header, rows) the profile gives for the 20 demo rows."""
    profile = parse_yaml(Path(profile_path).read_bytes())
    hsm = DemoHsm()
    rows = demo_rows()
    if any("." in f.name for f in profile.fields):
        rows = [{name: r[c] for name, c in JSON_SAMPLE_COLUMNS.items()} for r in rows]
    for f in profile.fields:
        if f.decrypt:
            for r in rows:                              # as giftcards_demo_enc
                r[f.name] = hsm.encrypt(r[f.name]) if r[f.name] is not None else None
    validate(profile, list(rows[0]))
    if profile.uses_token_key and profile.token_key_edek_id is None:
        profile = profile.with_token_key_edek_id(KEY_ID)
    needs_table = pipeline.needs_surrogate_table(profile)
    p = pipeline.BatchProcessor(profile, hsm=hsm, clock=clock, key_column="id" if "id" in rows[0] else None,
                                surrogate_key_edek_id=KEY_ID if needs_table else None)
    try:
        result = p.process(rows)
        surrogates = [None] * len(p.fields)
        by_domain = {}                                  # stands in for the deid_surrogate table
        for i in p.surrogate_indexes():
            t = p.transforms[i]
            known = by_domain.setdefault(t.domain, {})
            for h in result.hashes[i]:
                if h is not None and h not in known:
                    known[h] = t.new_surrogate()
            surrogates[i] = known
        return p.header, p.rows(result, surrogates)
    finally:
        p.close()


def table(header, rows) -> str:
    """A Markdown table."""
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join("" if v is None else "`" + v + "`" for v in r) + " |" for r in rows]
    return "\n".join(out)


def main(argv=None) -> int:
    a = argparse.ArgumentParser(description="Preview a DEID profile on the 20 demo rows, on this machine.")
    a.add_argument("profile", nargs="*", help="profile YAML files")
    a.add_argument("--all", action="store_true", help="the 3 demo profiles and the 4 sample profiles")
    args = a.parse_args(argv)
    paths = [Path(p) for p in args.profile]
    if args.all:
        paths += sorted(DEMO.glob("*.yml")) + sorted(SAMPLES.glob("*.yml"))
    if not paths:
        a.error("give a profile, or --all")
    for path in paths:
        header, rows = run(path)
        print("\n" + path.name + "\n\n" + table(header, rows))
    return 0


if __name__ == "__main__":
    sys.exit(main())
