# Sharing data safely: a guide to de-identified exports

**For:** internal teams that request, approve or build a file for a vendor.
**In short:** we never send a raw table to a vendor. A job reads the table, changes or
removes each sensitive column as an approved *profile* says, and writes one CSV.
Any column the profile doesn't list is left out.

> The privacy officer signs off every profile before it runs on real data. This guide
> explains the tool; it isn't legal advice. All values below are made up.

## One row, before and after

| Column | In our table | What the vendor gets | Method |
|---|---|---|---|
| Member ID | `M1234567` | `sv_Z4hG5BKUeW80nQHZ499HF6Q609fcJaKL` | `siv` |
| Email | `jane.doe@example.com` | `tk_jrfjByuWIgW3-8CUi-Y7mA` | `tokenize` |
| SSN | `000-12-3456` | `826-41-0300` | `fpe` |
| First name | `Jane` | `J***` | `mask` |
| Date of birth | `1985-03-14` | `1985` | `generalize` |
| ZIP | `60614-2231` | `606` | `generalize` |
| Card amount | `25.00` | `25.00` | `passthrough` |
| Card PIN | `4821` | *(no column)* | `drop` |

This shows the methods side by side. A real profile uses only what its vendor needs.

## How it works

```
 Our table  ──►  De-identification job  ──►  CSV + manifest  ──►  Vendor
                    ▲              ▲          (the CSV only is sent,
                    │              │           by the existing file transfer)
             approved profile    keys from hsm-core
```

1. **Someone writes a profile:** a short file listing each column and its method.
2. **The job checks it** and refuses to run if it breaks a rule, for example a PIN that isn't dropped.
3. **A dry run** shows what would happen, and writes nothing. Reviewers approve from that.
4. **The real run** writes the CSV and a *manifest*: which profile, which key, how many
   rows, and a checksum. The manifest holds no personal data.

## Which method should I use?

| I need to… | Use | Example | Can we get the value back? |
|---|---|---|---|
| Not send it | `drop` | *(no column)* | – |
| Show a hint of it, such as the last 4 | `mask` | `***-**-3456` | No |
| Keep it useful but less exact | `generalize` | `1985-03-14` → `1985` | No |
| Let the vendor match rows, and never reverse it | `tokenize` | `tk_jrfj…` | No |
| Let the vendor match rows, and reverse it ourselves later | `siv` | `sv_Z4hG…` | Yes, with the key |
| The same, where the vendor's system needs the original format | `fpe` | `826-41-0300` | Yes, with the key |
| Match rows in a safe-harbor file | `surrogate` | `S-NR7D9-R0WXG` | Yes, from our lookup table |
| Send it as it is | `passthrough` | `25.00` | It isn't changed |

"Match rows" means the same value always gives the same output, so the vendor can count
or join on it without knowing who it is.

**Take care with `fpe`.** Its output looks like a real SSN, phone or card number. Tell the
vendor which columns are encrypted, so nobody calls the number or reports a leak.

## Which rules apply?

Every profile names one legal basis, and the job enforces its rules.

| Basis | Typical use | What it allows |
|---|---|---|
| `minimum-necessary` | A vendor that ships cards, under a BAA | Any method. The reviewer checks that each column is needed |
| `safe-harbor` | Reporting, with no identifiable people | Names, contacts and SSNs dropped; IDs dropped or `surrogate`; birth dates to a year; ZIPs to 3 digits |
| `expert-determination` | Reporting that a statistician has approved | What the expert's report allows; the profile must name the report |

- **PINs, CVVs and activation codes are never exported,** on any basis.
- **`tokenize`, `siv` and `fpe` aren't allowed on identifiers under `safe-harbor`.** They are
  calculated from the real value; a surrogate is random.

## What a profile looks like

```yaml
id: example-vendor
version: 1
hipaa-basis: minimum-necessary
token-key-dek-name: deid-example-tok      # the key, by name
fields:
  - { name: member_id, phi: member-id,  method: siv, domain: member }
  - { name: ssn,       phi: ssn,        method: mask, keep-last: 4, preserve: ["-"] }
  - { name: dob,       phi: birth-date, method: generalize, to: birth-year }
  - { name: amount,                     method: passthrough }
output: { file: "example_{yyyyMMdd}.csv" }
```

- **`phi`** says what kind of personal data the column holds. The job can't spot an
  identifier you didn't label, so this is the line to review most carefully.
- **`domain`** keeps columns apart. Two columns with the same domain give matching tokens;
  different domains never match.

## How the keys work

- **One key per vendor.** Two vendors can't match their files to each other by comparing tokens.
- **One key covers every `tokenize`, `siv` and `fpe` column in a file.** The job derives a
  separate key for each method from it.
- **The profile names the key; it never holds it.** hsm-core keeps the key locked with a
  master key in the HSM, and gives it only to approved jobs.
- **A key can change on a schedule, such as each quarter.** Tokens then match within a
  quarter but not across quarters. Without a schedule they match for as long as the key is used.
- **If a key is destroyed, its `siv` and `fpe` values can't be reversed.** Decide how long
  you need that before setting an expiry.

## Who does what

| Step | Who |
|---|---|
| Say which columns the vendor needs, and why | Requesting team |
| Write the profile and do the dry run | Data engineering |
| Review the profile and dry run | Data owner |
| Sign off the legal basis | Privacy officer |
| Schedule the run and the file transfer | Data engineering |

Any change to a profile goes through the same steps.

## Questions people ask

**Can the vendor reverse any of it?** Not `tokenize`, `siv`, `fpe` or `surrogate`, without
our key or lookup table. `mask` and `generalize` do leave part of the value visible.

**Is an `fpe` or `siv` file anonymous?** No. We can reverse it, so protect the file as
sensitive data.

**Why do two rows have the same token?** It's the same person, which is the point. It also
means the vendor can see how often a token appears.

**Do leading zeros survive?** Yes. SSNs and ZIPs are handled as text.

**What if a value is empty or wrong?** Empty stays empty. A value the method can't handle,
such as a 4-digit number with `fpe`, stops the run, and no CSV is left behind.

**A vendor sent back a token. Who is it?** Ask the data owner. `siv` and `fpe` can be
reversed with the key, but there's no self-service tool for it yet.

## Try it

[The demo](../../hsm-databricks-udf/jobs/demo/README.md) has 20 made-up rows and a profile
for every method. You can preview it on your own machine in a minute, or run it on Databricks.

**Status:** the job is tested locally. It hasn't been run on a Databricks workspace yet.

## Words used here

| Word | Meaning |
|---|---|
| Profile | The approved list of columns and methods for one vendor |
| Manifest | The record of a run, kept with the CSV |
| Token | A code that stands in for a value |
| Key (DEK) | The secret that makes a vendor's tokens |
| Master key (KEK) | The key that locks other keys |
| hsm-core | Our key service |
| PHI | Health information that can identify a person |
| BAA | The contract that lets a vendor handle PHI |

**More detail:** [the platform as a whole](PLATFORM_GUIDE.md) ·
[design and every option](DEIDENTIFICATION.md) ·
[Databricks deployment](../../hsm-databricks-udf/DEID_DEPLOYMENT.md) ·
[key lifecycle](KEK_LIFECYCLE.md)
