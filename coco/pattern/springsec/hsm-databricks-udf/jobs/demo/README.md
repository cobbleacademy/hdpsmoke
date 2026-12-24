# DEID demo: 20 rows through every method

One table of made-up gift-card rows, and profiles that between them use every
de-identification method. For what the methods are for, see the
[guide](../../../java/docs/DEID_GUIDE.md).

| File | What it is |
|---|---|
| [`giftcards_demo.sql`](giftcards_demo.sql) | The table: 20 rows, 16 columns |
| [`a-no-keys.yml`](a-no-keys.yml) | `mask`, `generalize`, `passthrough`, `drop` |
| [`b-token-key.yml`](b-token-key.yml) | `siv`, `tokenize`, `fpe` |
| [`c-surrogate.yml`](c-surrogate.yml) | `surrogate`, in a safe-harbor profile |
| [`demo_notebook.py`](demo_notebook.py) | A notebook that runs all of it on Databricks |
| [`preview.py`](preview.py) | The same profiles on your own machine, no Databricks |

> The profiles and rows are tested locally through the job's own validator and row
> processor. The SQL file and the notebook have not been run on a Databricks workspace yet.

## Quickest look: your own machine

Python 3.10 or later, from `hsm-databricks-udf/`:

```bash
python3 -m venv ~/.venvs/deid-demo && ~/.venvs/deid-demo/bin/pip install pyyaml "cryptography>=42"
```

```bash
PYTHONPATH=src ~/.venvs/deid-demo/bin/python jobs/demo/preview.py jobs/demo/a-no-keys.yml
```

```bash
PYTHONPATH=src ~/.venvs/deid-demo/bin/python jobs/demo/preview.py --all
```

It uses a fixed, public test key, so its tokens are the same on every machine and
differ from the ones hsm-core's keys give. Use it with the demo rows only. Edit a
profile and run it again to try another option.

## On Databricks

### Set up (once)

1. Build and check the wheel ([`DEID_DEPLOYMENT.md`](../../DEID_DEPLOYMENT.md) section 4).
2. Run [`giftcards_demo.sql`](giftcards_demo.sql) in a SQL editor, with `<catalog>` replaced.
3. Upload the wheel, the profiles and the notebook, from `hsm-databricks-udf/`:

```bash
export CATALOG=<catalog>
```

```bash
databricks fs cp dist/hsm_databricks_udf-0.1.0-py3-none-any.whl "dbfs:/Volumes/$CATALOG/deid_test/libs/" --overwrite
```

```bash
for f in jobs/demo/*.yml ../java/hsm-bulk-client/config-examples/deid-profiles/*.yml; do databricks fs cp "$f" "dbfs:/Volumes/$CATALOG/deid_test/deid/profiles/$(basename "$f")" --overwrite; done
```

```bash
databricks workspace import "/Users/<you>/deid_demo" --file jobs/demo/demo_notebook.py --format SOURCE --language PYTHON --overwrite
```

4. Open the notebook, attach it to serverless, fill in the `Catalog` box and run it
   from the top, stopping at the step you're set up for.

### What each step needs

| Step | Needs | Shows |
|---|---|---|
| A | Databricks only | `mask`, `generalize`, `passthrough`, `drop` |
| B | A, plus hsm-core: the job's `app_id`, secrets and network ([`DEID_DEPLOYMENT.md`](../../DEID_DEPLOYMENT.md) sections 2, 3 and 6), and the key name below | `siv`, `tokenize`, `fpe` |
| C | B, plus the surrogate table and its role (section 5) | `surrogate` |
| Sample profiles | C, plus the encrypted copy below | The four vendor profiles in `java/hsm-bulk-client/config-examples/deid-profiles/` |

**Before step B,** register the token key's name with `key_use` `token`. It must not rotate by age, or the
run is refused. `rotation_policy: none` keeps one key; `calendar` with
`"rotation_period": "P3M", "strict": true` gives a new one each quarter:

```bash
curl -X POST "$BASE/admin/kek-registry" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id":"giftcard-deid-databricks","dek_name":"deid-demo-tok","kek_name":"<kek_name>","key_use":"token","rotation_policy":"none"}'
```

`$BASE` is hsm-core's address ending in `/api/sensec/hsm/v1`. The job's `app_id` needs
`dek_issue` and `dek_unwrap`.

**Before step C,** register the surrogate table's key name:

```bash
curl -X POST "$BASE/admin/kek-registry" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id":"giftcard-deid-databricks","dek_name":"deid-demo-surrogate","kek_name":"<kek_name>","key_use":"surrogate"}'
```

### Run a profile as a job

The step A profile through the test job already in the repo. `<job_id>` is printed by
the first command, after `<catalog>` is replaced in the file:

```bash
databricks jobs create --json @jobs/test/deid-plain-test.json
```

```bash
databricks jobs run-now <job_id> --python-params "[\"--profile\",\"/Volumes/$CATALOG/deid_test/deid/profiles/a-no-keys.yml\",\"--source-table\",\"$CATALOG.deid_test.giftcards_demo\",\"--key-column\",\"id\",\"--output-root\",\"/Volumes/$CATALOG/deid_test/deid_out/demo_a\"]"
```

For B and C, start from `jobs/test/deid-surrogate-test.json`, which has the hsm-core and
database settings, and change `--profile`, `--source-table` and `--output-root`.

## What you should see

Some of the 20 source rows:

| id | member_id | first_name | last_name | ssn | dob | age | email | phone | zip | card_number |
|---|---|---|---|---|---|---|---|---|---|---|
| `1` | `M1234567` | `Jane` | `Doe` | `000-12-3456` | `1985-03-14` | `41` | `jane.doe@example.com` | `312-555-0142` | `60614-2231` | `9999-0000-0000-0017` |
| `3` | ` M1234567 ` | `Jane` | `Doe` | `000123456` | `1985-03-14` | `41` | `Jane.Doe@Example.com` | `(312) 555-0142` | `60614` | `9999000000000033` |
| `4` | `M7654321` | `Raj` | `Patel` | `000-45-0078` | `1936-07-01` | `90` | `raj.patel@example.com` | `603-555-0118` | `03601` | `9999-0000-0000-0041` |
| `7` | `M0000042` | `Ann` | `Li` | `000-00-0042` | `1931-01-15` | `95` | `al@example.com` | `802-555-0107` | `05901` | `9999-0000-0000-0074` |
| `18` | `M8099990` | `Noah` | `Kim` | `666-12-0909` | `1936-12-30` | `89` | `noah.kim@example.com` | `808-555-0120` | `96813` | `9999-0000-0000-0181` |
| `20` | `M9999999` |  |  |  |  |  |  |  |  |  |

### A: no keys

| id | first_name | last_name | ssn | email | phone | dob | age | zip | issued_date | amount |
|---|---|---|---|---|---|---|---|---|---|---|
| `1` | `J***` | `*****` | `***-**-3456` | `j*******@example.com` | `########0142` | `1985` | `40-49` | `606` | `2026` | `25.00` |
| `3` | `J***` | `*****` | `*****3456` | `J*******@Example.com` | `##########0142` | `1985` | `40-49` | `606` | `2026` | `-5.00` |
| `4` | `R**` | `*****` | `***-**-0078` | `r********@example.com` | `########0118` | `<=1936` | `90+` | `000` | `2026` | `100.00` |
| `7` | `A**` | `*****` | `***-**-0042` | `a*@example.com` | `########0107` | `<=1936` | `90+` | `000` | `2025` | `75.00` |
| `18` | `N***` | `*****` | `***-**-0909` | `n*******@example.com` | `########0120` | `<=1936` | `80-89` | `968` | `2025` | `80.00` |
| `20` |  |  |  |  |  |  |  |  |  | `10.00` |

- **Row 3** is the same person as row 1, typed differently. `mask` works on the text as it is.
- **Rows 4 and 7:** ages over 89 are capped, and ZIP3s with few residents (036, 059) become `000`.
- **Row 18** is 89 with a 1936 birthday: `birth-year` caps by year, `age-band` by age.
- **Row 20:** empty stays empty.
- In the CSV, row 3's amount is `'-5.00`: the apostrophe stops a spreadsheet reading it as a formula.
- `<=1936` is for a run in 2026; it moves with the year of the run.

### B: token key

From `preview.py`. With hsm-core's key the values differ but the pattern is the same:

| id | member_id | email | ssn | phone | card_number | amount |
|---|---|---|---|---|---|---|
| `1` | `sv_Z4hG5BKUeW80nQHZ499HF6Q609fcJaKL` | `tk_jrfjByuWIgW3-8CUi-Y7mA` | `826-41-0300` | `642-595-6107` | `4851-5760-6457-4669` | `25.00` |
| `2` | `sv_Z4hG5BKUeW80nQHZ499HF6Q609fcJaKL` | `tk_jrfjByuWIgW3-8CUi-Y7mA` | `826-41-0300` | `642-595-6107` | `5673-6279-1210-3995` | `10.00` |
| `3` | `sv_Z4hG5BKUeW80nQHZ499HF6Q609fcJaKL` | `tk_jrfjByuWIgW3-8CUi-Y7mA` | `826410300` | `(642) 595-6107` | `5306194225130911` | `-5.00` |
| `4` | `sv_lJWyMa2JAtSKgrhosV-lZFtYJizSfOrH` | `tk__eChbYVFOMgOh31IcXhkzw` | `096-70-7403` | `436-829-0545` | `1502-4240-1655-0186` | `100.00` |
| `7` | `sv_gJOW9_vSvGe7NsF9BINeZvgW9OQ0AUVz` | `tk_5NrWwsfVo-m_3csJ9UZt5Q` | `799-00-6309` | `259-914-1601` | `2200-1719-3400-7875` | `75.00` |

- **Rows 1 to 3** are one member: same `siv` token, `tokenize` token, SSN and phone digits.
  `normalize` handles the spaces and the upper case.
- **`fpe` keeps the format,** so row 3's undashed SSN stays undashed.
- **`fpe` output looks real.** Nothing in the file says it's encrypted; tell the vendor.

### C: surrogate

Surrogates are random, so yours will differ. Check that:

- rows 1 to 3 share one `member_ref`, and all three `card_ref` values differ;
- a second run gives every member the same `member_ref` as the first;
- there is no name, SSN, email or phone column.

## The sample profiles

The four vendor profiles mark `email` or `card_number` as `decrypt: true`, so they need
encrypted columns:

1. The notebook makes them, in table `giftcards_demo_enc`, with the `hsm_encrypt_detail`
   function ([`sql/create_functions.sql`](../../sql/create_functions.sql)); you need
   `EXECUTE` on it. The shorter `hsm_encrypt` can't be used to fill a table: Databricks
   refuses it with `SECRET_FUNCTION_INVALID_LOCATION`
   ([`DEPLOYMENT.md`](../../DEPLOYMENT.md), "Two calling patterns"). In `enforce` mode,
   first register `demo.giftcards.email` and `demo.giftcards.card_number` to the
   function's `app_id`.
2. Let the job decrypt both columns. `owner_app_id` is the `app_id` the function uses:

```bash
for c in email card_number; do curl -X POST "$BASE/admin/dek-grants" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" -H "Content-Type: application/json" -d "{\"grantee_app_id\":\"giftcard-deid-databricks\",\"owner_app_id\":\"databricks-udf\",\"dek_name\":\"demo.giftcards.$c\",\"scope\":\"decrypt\"}"; done
```

3. Run the last section of the notebook. These file names hold the date, so a second run on
   the same day is refused until you move the first file.

## Clean up

This drops the whole test schema, including anything else you put in it:

```sql
DROP SCHEMA <catalog>.deid_test CASCADE;
```

In the surrogate database, only if it's one used for testing:

```sql
DELETE FROM deid_surrogate WHERE scope = 'demo-vendor';
```

The `zen-reporting` and `json-source-example` samples write under scope `zen-analytics`.
Delete that scope too only if no real export uses it.
