# Databricks notebook source
# MAGIC %md
# MAGIC # DEID demo: 20 made-up rows
# MAGIC Run the steps in order; see `jobs/demo/README.md` for the setup of each.
# MAGIC **A** needs Databricks only. **B** also needs hsm-core. **C** also needs the surrogate table.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
catalog = dbutils.widgets.get("catalog")
assert catalog, "fill in the Catalog box at the top, then run this cell again"

# COMMAND ----------

# MAGIC %pip install "/Volumes/$catalog/deid_test/libs/hsm_databricks_udf-0.1.0-py3-none-any.whl" "psycopg[binary]==3.2.3"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import glob
import os

from hsm_databricks_udf.deid import cli

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = CATALOG + ".deid_test"
VOLUMES = "/Volumes/" + CATALOG + "/deid_test"
PROFILES = VOLUMES + "/deid/profiles/"


def job(profile, folder, table="giftcards_demo", query=None):
    """The hsm-deid arguments for one profile."""
    source = ["--source-query", query] if query else ["--source-table", SCHEMA + "." + table]
    return ["--profile", PROFILES + profile, *source, "--key-column", "id",
            "--output-root", VOLUMES + "/deid_out/" + folder, "--triggered-by", "demo-notebook"]


def run(args):
    """Runs hsm-deid and stops the notebook if it failed; the reason is printed above the error."""
    status = cli.run(args)
    assert status == 0, "hsm-deid returned " + str(status)


def show(folder):
    """The newest CSV in the folder, as a table."""
    newest = max(glob.glob(VOLUMES + "/deid_out/" + folder + "/*.csv"), key=os.path.getmtime)
    print(newest)
    display(spark.read.csv(newest, header=True))

# COMMAND ----------

# MAGIC %md ## The source rows

# COMMAND ----------

display(spark.table(SCHEMA + ".giftcards_demo").orderBy("id"))

# COMMAND ----------

# MAGIC %md ## A. No keys: mask, generalize, passthrough, drop

# COMMAND ----------

A = job("a-no-keys.yml", "demo_a")
run(A + ["--dry-run", "--sample", "20"])     # prints the review, writes nothing

# COMMAND ----------

run(A)
show("demo_a")

# COMMAND ----------

# MAGIC %md ## B. Token key: siv, tokenize, fpe
# MAGIC Replace the values in `<…>`. Names only: the secrets stay in the scope.

# COMMAND ----------

HSM = ["--secret-scope", "hsm",
       "--hsm-base-url", "https://<hsm-core-service host>/api/sensec/hsm/v2",
       "--hsm-api-version", "V2",
       "--hsm-app-id", "giftcard-deid-databricks",
       "--hsm-auth-mode", "STATIC",
       "--hsm-private-key-key", "deid-private-key",
       "--hsm-token-key", "deid-token",
       "--hsm-ca-cert-key", "deid-ca-bundle"]

B = job("b-token-key.yml", "demo_b")
run(B + HSM + ["--dry-run", "--sample", "20"])

# COMMAND ----------

run(B + HSM)
show("demo_b")

# COMMAND ----------

# MAGIC %md ## C. Safe harbor: surrogate
# MAGIC The first cell creates the surrogate-table key, or reuses it, and prints its `edek_id`.
# MAGIC Its name must be registered with `key_use` `surrogate` first (README.md).

# COMMAND ----------

run(["--init-key", "--name", "deid-demo-surrogate"] + HSM)

# COMMAND ----------

DB = ["--surrogate-key-edek-id", "<edek_id from the cell above>",
      "--surrogate-db", "lakebase",              # or postgres
      "--surrogate-db-host", "<instance host>",
      "--surrogate-db-name", "databricks_postgres",
      "--surrogate-db-user", "deid_export",
      "--surrogate-db-password-key", "deid-surrogate-db-password"]

C = job("c-surrogate.yml", "demo_c")
run(C + HSM + DB + ["--dry-run", "--sample", "20"])

# COMMAND ----------

run(C + HSM + DB)
show("demo_c")

# COMMAND ----------

# MAGIC %md ## The four sample vendor profiles
# MAGIC They read encrypted columns. The first cell makes a copy of the table with `email` and `card_number`
# MAGIC encrypted; add the grants before running the profiles (README, "The sample profiles").

# COMMAND ----------

import json

# The credentials of the app that owns the encrypted columns. They're read here, on the driver, and passed
# as a parameter: Databricks refuses SQL's secret() in a statement that writes a table (DEPLOYMENT.md).
creds = json.dumps({
    "HSM_SERVICE_BASE_URL": "https://<hsm-core-service host>/api/sensec/hsm/v2",
    "HSM_API_VERSION": "V2",
    "HSM_APP_ID": "databricks-udf",
    "HSM_AUTH_MODE": "STATIC",
    "HSM_PRIVATE_KEY_PEM": dbutils.secrets.get(scope="hsm", key="databricks-udf-private-key"),
    "HSM_BEARER_TOKEN": dbutils.secrets.get(scope="hsm", key="databricks-udf-token"),
    "HSM_CA_CERT_PEM": dbutils.secrets.get(scope="hsm", key="databricks-udf-ca-bundle"),
})
ENCRYPT = "main.hsm.hsm_encrypt_detail"          # change if the function is elsewhere

spark.sql(f"""
    CREATE OR REPLACE TABLE {SCHEMA}.giftcards_demo_enc AS
    SELECT * EXCEPT (email, card_number),
           CASE WHEN email IS NOT NULL
                THEN {ENCRYPT}(email, 'demo.giftcards.email', 'pii', :creds) END AS email,
           CASE WHEN card_number IS NOT NULL
                THEN {ENCRYPT}(card_number, 'demo.giftcards.card_number', 'pci', :creds) END AS card_number
    FROM {SCHEMA}.giftcards_demo""", args={"creds": creds})
display(spark.sql(f"SELECT id, email, card_number FROM {SCHEMA}.giftcards_demo_enc ORDER BY id LIMIT 3"))

# COMMAND ----------

# MAGIC %md The next two cells make copies of two profiles that use the demo's token key.

# COMMAND ----------

run(["--init-key", "--name", "deid-demo-tok"] + HSM)     # prints the edek_id for the next cell

# COMMAND ----------

TOKEN_EDEK_ID = "<edek_id from the cell above>"
for name, old, new in [("acme-fulfillment.yml", "00000000-0000-4000-8000-000000000000", TOKEN_EDEK_ID),
                       ("lumen-quarterly.yml", "token-key-dek-name: deid-giftcard-lumen-tok",
                        "token-key-dek-name: deid-demo-tok")]:
    with open(PROFILES + name, encoding="utf-8") as f:
        text = f.read()
    assert old in text, name
    with open(PROFILES + "demo-" + name, "w", encoding="utf-8") as f:
        f.write(text.replace(old, new))

# COMMAND ----------

run(job("demo-acme-fulfillment.yml", "sample_acme", table="giftcards_demo_enc") + HSM)
show("sample_acme")

# COMMAND ----------

run(job("demo-lumen-quarterly.yml", "sample_lumen", table="giftcards_demo_enc") + HSM)
show("sample_lumen")

# COMMAND ----------

run(job("zen-reporting.yml", "sample_zen", table="giftcards_demo_enc") + HSM + DB)
show("sample_zen")

# COMMAND ----------

# json-source-example.yml names nested JSON fields; this query gives the flat table those names.
NESTED = """
SELECT id, member_id, first_name AS `name.first`, dob, zip AS `address.zip`, email,
       card_number AS `cards[].card_number`, issued_date AS `cards[].issued`,
       amount AS `cards[].amount`, card_pin AS `cards[].pin`
FROM """ + SCHEMA + """.giftcards_demo_enc"""
run(job("json-source-example.yml", "sample_json", query=NESTED) + HSM + DB)
show("sample_json")
