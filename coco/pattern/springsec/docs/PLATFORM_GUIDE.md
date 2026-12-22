# Protecting sensitive data: what our encryption platform does

**For:** anyone who wants to know what the platform is and what it can do. No technical
background needed.
**In one sentence:** it turns sensitive data into unreadable text, and only approved
applications can turn it back.

*Last reviewed: December 2026. What changes over time is in one place: [What's ready](#whats-ready).*

## Why we need it

We hold data such as Social Security numbers, emails, phone numbers and documents. If a
database or a file is copied or stolen, whoever has it can read it. With the platform, the
protected parts are only scrambled text to them.

## How it works

Think of a bank vault:

1. Each piece of data goes in a **locked box** with its own key.
2. That key is itself locked, using a **master key**.
3. The master key sits in a **hardware vault** and never leaves it.
4. To open a box, an application must prove who it is and have permission.

```
 Saving:    000-12-3456  ──►  platform locks it    ──►  v1.8fK2…  (this is what we store)
 Reading:   v1.8fK2…     ──►  is this app allowed?  ──►  yes: 000-12-3456
                                                    └─►  no:  refused
```

## What it can do

| Capability | What it means for you |
|---|---|
| **Protect single values** | An application locks or unlocks an SSN or phone number as it works |
| **Protect data in bulk** | One job locks millions of database rows or many files |
| **Protect documents** | Files are stored locked, and an approved application opens them for its users |
| **Work with analytics tools** | Spark and Databricks can use protected data, with permission |
| **Share safely with vendors** | Personal details are masked, replaced or removed before a file goes out ([guide](DEID_GUIDE.md)) |
| **Control access** | An application can open its own data, and other data only if it's been granted |
| **Keep a record** | Requests to unlock data or use a key are logged: which application, and when |
| **Change keys regularly** | Keys are replaced without users noticing |
| **Retire old keys** | Old data can be made permanently unreadable, or kept readable for legal reasons |

## Everyday examples

- **Customer service.** An approved screen shows a customer's phone number. The database
  behind it holds only locked text.
- **A vendor report.** The vendor gets purchase totals and random IDs, not names.
- **A lost backup.** The protected columns are locked, and the keys that would open them
  aren't usable without the vault.

## Lock it, replace it or hide it?

| You need to… | Do this | Example |
|---|---|---|
| Store it safely and read it back later | **Encrypt** | `000-12-3456` → `v1.8fK2…` |
| Let someone match records without seeing the value | **Replace** it with a token | `M1234567` → `sv_Z4hG…` |
| Show only a hint | **Mask** it | `000-12-3456` → `***-**-3456` |
| Share something less exact | **Generalize** it | `1985-03-14` → `1985` |
| Not share it | **Remove** it | *(no column)* |

## What it doesn't do

- **It can't stop misuse by someone who is allowed to see the data.** It can show which
  application asked for it.
- **It protects only the data that teams send through it.**
- **It can't bring back data whose key has been permanently destroyed.** That is deliberate.

## The technology behind it

You don't need this part to use the platform. It answers one question: is it strong and
standard? We use published, widely reviewed methods, not our own encryption.

| Term | In plain words | What we use it for |
|---|---|---|
| **AES-256** | A widely used standard lock | Locks the data |
| **GCM** | A way of using AES that adds a tamper seal | Locked data that has been changed won't open |
| **IV** | A fresh random value for each lock | The same SSN locked twice looks different each time |
| **DEK** (data key) | The key to a box | Locks and unlocks data |
| **KEK** (master key) | The key that locks other keys | Protects the data keys |
| **Azure Managed HSM**, part of Azure Key Vault | Microsoft's hardware vault | Holds the master key |
| **RSA-OAEP** | A lock anyone can close, but only one holder can open | Locks the data keys, in storage and on their way to an application |
| **Bouncy Castle FIPS** | A tested encryption library | Does the locking in our Java services |
| **NIST and FIPS** | The US standards body, and the standards it publishes | Decide which methods we use |
| **FF1 and AES-SIV** | Special ways of using AES | Give the same result every time, for vendor files that must match |

Putting it together: `000-12-3456` + data key + random IV → AES-256-GCM → `v1.8fK2…`,
which carries the locked text, the IV and the tamper seal.

Not every part uses the same library: the Databricks functions use a different one. Ask the
platform team before stating a certification to an auditor or a customer.

## What's ready

Update this table when something changes. "Built" means it exists and is tested in our code;
ask the platform team whether it's switched on where you need it.

| Capability | Status |
|---|---|
| Protecting single values, bulk data and documents | Built |
| Access control and record keeping | Built |
| Regular key changes | Built |
| Spark and Databricks functions | Built |
| Vendor files | Built; the Databricks version hasn't been run on a real workspace yet |
| Retiring old keys on a schedule | Built, switched off by default |
| Emergency recovery of a retired key | Built, switched off by default; approvers still to be named |

## Common questions

**Will I notice it?** Usually not. Your application does the work.

**Can administrators read everything?** Access to the database shows only locked text. A few
specially approved applications can unlock data they don't own, and that is logged.

**Does it slow things down?** Each request adds a small step. For large volumes, jobs use a
faster route that locks data where it already is.

**What if a key is changed? Is my old data lost?** No. Changing a key doesn't affect data
already locked. Only retiring a key does, and that has to be set up on purpose.

**What if the platform is down?** Applications can't lock or unlock new data until it's back.
Stored data stays safe.

## Getting started: onboarding your application

Onboarding gives your application an identity, permission and keys. Your team decides and
prepares a few things; the platform team registers them.

### The steps

| Step | Who |
|---|---|
| 1. Fill in the request below | Your team |
| 2. Choose how your application will sign in | Your team, with the platform team |
| 3. Create the sign-in identity and key files | Your team, with your Azure team if needed |
| 4. Register the application, its permissions and its public keys | Platform team |
| 5. Set up the data keys and their rules | Platform team, from your request |
| 6. Try it in a test environment | Both |
| 7. Approve and repeat for production, with new keys | Both |

### What to put in the request

| We need to know | Example |
|---|---|
| Application name, owning team and a contact | Member portal, Portal team |
| Application ID: a short name that never changes | `member-portal` |
| What sensitive data you hold, and where | SSN and email, in a customer database |
| What it needs to do | Lock, unlock, or both. Ask only for what you need |
| How you'll use it | Single values, bulk job, documents, Spark or Databricks, vendor file |
| How much data, and how often | 2 million rows once, then 500 a day |
| Whether it reads another application's data | Yes: that owner must agree |
| Whether any of it goes to a vendor | If so, see the [vendor file guide](DEID_GUIDE.md) |

### How your application signs in

Choose one:

| Way to sign in | What you need | Good for |
|---|---|---|
| **Service principal** (Microsoft Entra ID) | A service principal: an account for an application, not a person | Applications already in Azure |
| **Signed token** (self-signed JWT) | A signing key pair. The application signs its own short-lived pass, valid for 5 minutes at most | Applications that can't easily use Entra ID |
| **Client certificate** (mTLS) | A certificate and its private key | Only where the platform team has switched it on |
| **Fixed token** | A token issued to you, renewed when it expires | Testing and simple jobs |

Signing in proves who you are. What you may do is set separately, in step 4.

### Keys and files you may need

A key pair has two halves, usually saved as `.pem` text files. The **public** half can be
shared. The **private** half is a secret, like a password.

| Item | What it's for | Who needs it | Give us | Keep secret |
|---|---|---|---|---|
| **Transport key pair** | Data keys are sent to you locked, so only you can open them | Anyone who locks or unlocks data on their own side: bulk jobs, documents, Spark, Databricks | Public PEM | Private PEM |
| **Signing key pair** | Signs your application's own token | Signed-token sign-in | Public PEM | Private PEM |
| **Client certificate** | Proves who you are when connecting | Client-certificate sign-in | Certificate PEM | Private key PEM |
| **Service principal** | Signs in through Entra ID | Service-principal sign-in | Its application ID | Its secret or certificate |
| **CA certificate** | Lets your application trust our server | Anyone whose systems don't already trust it | Nothing: we give it to you | Not secret |

- **Never send a private key or a secret** to anyone, including us, by email, chat or ticket.
- **Keep them in a vault,** such as Azure Key Vault or a Databricks secret scope, not in code.
- **Use different keys** for test and production, and for signing and transport.
- An application that only sends single values to the platform doesn't need a transport key pair.

### Choices about your data keys

The platform creates the data keys (DEKs). You choose how they behave:

| Choice | What it means | If you don't choose |
|---|---|---|
| **Key name** (`dek_name`) | A name for one kind of data, such as `customers.ssn`, so it can be controlled on its own | Each value gets its own unnamed key |
| **Data label** (classification) | The kind of data, such as `pii`, used in reports | No label |
| **Master key** (KEK) | Which master key protects it | The platform's default |
| **Rotation** | How often a new key takes over: by age, by calendar (such as each quarter), or never | By age |
| **Expiry** | What happens to old keys: kept, destroyed, or stored for emergencies | Kept |
| **Grace period** | How many days an old key still works before it expires | 30 days |
| **Legal hold** | Stops old keys being retired while it's on | Off |

**Take care with expiry.** Once a key is destroyed, the data it locked can't be read again.

### What else you need, by use

| You want to… | Also needed |
|---|---|
| Protect single values | A network connection to the platform |
| Run a bulk job | Transport key pair, and access to the source and target database or storage |
| Show locked documents | Transport key pair, read access to the storage, and permission from the application that locked them |
| Use Spark or Databricks | Transport key pair, a place for secrets, and a network connection from the workspace |
| Send a vendor file | An approved profile, a key for that vendor, and a decision from Privacy |

### You're ready when

- your application can lock a test value and read it back;
- it's refused something it wasn't given permission for;
- both show up in the activity record;
- your secrets are in a vault, and someone is named to renew them.

## Words used here

| Word | Meaning |
|---|---|
| Encrypt / decrypt | Lock / unlock |
| Token | A code that stands in for a value |
| Key | The secret that locks and unlocks data |
| Vault, or HSM | Special hardware that guards the master key |
| Grant | Permission for one application to use another's data |
| PEM | A text file that holds a key or a certificate |
| Service principal | A sign-in account for an application, in Microsoft Entra ID |
| JWT | A short signed pass that says who is calling |

**For engineers:** [components](COMPONENTS.md) · [onboarding an application](APP_ONBOARDING.md) ·
[registering keys](ADMIN_OPERATIONS.md) · [access control](AUTHORIZATION.md) · [key lifecycle](KEK_LIFECYCLE.md) ·
[vendor files](DEIDENTIFICATION.md)
