### ERPNext Moldova Banking

Frappe/ERPNext app for Moldova banking workflows: MAIB API (statements and payments), DBO file import, bank transaction automation, BNM FX rates, and Telegram notifications.

**Current version: 3.1.0** (ERPNext v15 / Frappe v15). Branch `v3`.

| Line | What it is |
|---|---|
| Tag [`v1.0.0`](https://github.com/evghenin/erpnext_moldova_banking/releases/tag/v1.0.0) | Last release before MAIB API (file import, automation, BNM) |
| Tag [`v2.0.0`](https://github.com/evghenin/erpnext_moldova_banking/releases/tag/v2.0.0) | MAIB API, Bank Payment Instruction for suppliers, Active Hours, Telegram |
| Tag [`v2.1.0`](https://github.com/evghenin/erpnext_moldova_banking/releases/tag/v2.1.0) | Shareholder and Employee payments, company bank account from the party default |
| Tag [`v2.2.0`](https://github.com/evghenin/erpnext_moldova_banking/releases/tag/v2.2.0) | Bank Payment Instruction opened from selected Purchase Invoices, Victoriabank fallback for BNM rates |
| Tag [`v2.3.0`](https://github.com/evghenin/erpnext_moldova_banking/releases/tag/v2.3.0) and branch `v2` | Unsaved Bank Payment Instruction from a Purchase Invoice, correctable payment date, invoice cancel while linked |
| Tag [`v3.0.0`](https://github.com/evghenin/erpnext_moldova_banking/releases/tag/v3.0.0) | MAIB statement uses the operational date, and Bank Transaction stores the bank operation id |
| Tag [`v3.1.0`](https://github.com/evghenin/erpnext_moldova_banking/releases/tag/v3.1.0) and branch `v3` | MAIB card-account statements, 31-day statement periods, and cancel of a Bank Payment Instruction that was never sent |

### Features

#### Moldova Banking Settings
Single DocType that groups configuration:

| Tab | Purpose |
|---|---|
| **Details** | **Enable Active Hours** plus weekday/time windows; map Company, Customer, Supplier, Shareholder, and Employee tax-id fields; Romanian language for payment descriptions |
| **Automation** | Rules that create Payment Entry / Journal Entry from submitted Bank Transactions |
| **MAIB API** | Per-company OAuth credentials, Test/Production URLs, statement sync, outward payments, auto Payment Entry from statement |
| **Telegram** | Bot notifications for new Bank Transactions (filters + message fields) |
| **Exchange Rates** | BNM rates API key and Currency Exchange Settings helper |

When **Enable Active Hours** is on, at least one period is required (day of week, time from, time to). Same-day windows must have Time From earlier than Time To. Overnight windows are allowed by setting Time From later than Time To (for example Tuesday 22:00–06:00). Scheduled MAIB API statement sync runs only inside a matching period. Manual **Fetch Statement** is not restricted. Statement Sync Accounts still control frequency (every 15 minutes, etc.) per bank account.

Residency (`Resident` / `Non-Resident`) is stored on Company, Customer, Supplier, Shareholder, and Employee, immediately after Tax ID. The field is created on migrate/install if another Moldova app has not already added it.

**Tax ID** (`tax_id`, unique) is added on Shareholder (after Title) and Employee (after Bank Name) on migrate/install when that field is not already present. Shareholder IDNO field and Employee IDNO field in settings default to `tax_id`.

#### MAIB statement sync
- Manual **Fetch Statement** and scheduled sync per bank account
- Scheduled API sync is skipped outside **Active Hours** when that feature is enabled and periods are configured
- Parses account-statement XML into `Bank Transaction` and stores the bank operation id on `transaction_id`
- A repeat is the same bank account and `transaction_id`, whatever the posting date
- Without a transaction id, a repeat is the same account, document number, payer, amount, currency, and a date within 7 days
- API statement dates are the operational dates used by the maib business statement file
- Periods longer than 31 days are split into consecutive MAIB requests
- Before each statement request the app calls GET ACCOUNTS and uses the product returned for that account (`Operational`, `Card`, `Deposit`, or `Loan`)
- Card-account statements are requested in the Card section; Transfer Details are not loaded for those lines
- Optionally loads Transfer Details when MAIB accepts the identity; otherwise keeps the statement description
- Stepped progress UI for manual fetch (list → per-transaction details/create)

#### MAIB outward payments
- **Bank Payment Instruction** (not Payment Order): payment date, payer IBAN, beneficiary, residency, amount, and a required instruction to the bank
- Party types: Company, Customer, Supplier, Shareholder, Employee
- **Company Bank Account** comes from the Customer or Supplier **Default Bank Account** when that account belongs to the paying company; otherwise the company bank account marked default
- Supplier and Customer payments list one or more **Purchase Invoices** (also created from a Purchase Invoice). Amount and the instruction to the bank are filled from those invoices
- Company, Shareholder, and Employee payments hide the invoice table. Amount and the instruction to the bank are entered manually
- Send Ordinary MDL transfers, poll status
- Cancel is allowed while the instruction is still **Not Sent**, and after the bank returns Rejected or Canceled
- Optional **Auto Payment Entry from Statement**: match executed instruction ↔ Bank Transaction → Payment Entry → reconcile

#### DBO / file import
- **Moldova Bank Statement Import** for MAIB DBO statement files (current/card accounts)
- Same duplicate check and party resolution by IDNO. A DBO file has no bank operation id, so a file line matches an API line by account, document number, payer, amount, currency, and date

#### Telegram notifications
One message per new Bank Transaction when enabled.

Filters:
- via file import / via API
- incoming / outgoing
- matched Automation / not matched Automation

Message fields (optional): company, sender/receiver name, IDNO/IDNP, amount+currency, description, payment date.

Header format: `Incoming Bank Transaction ACC-BTN-…` / `Outgoing Bank Transaction ACC-BTN-…`.

#### BNM exchange rates
Protected endpoint + helpers to regenerate the API key and wire ERPNext **Currency Exchange Settings**.

### Installation (v3.1.0)

```bash
cd $PATH_TO_YOUR_BENCH
bench get-app https://github.com/evghenin/erpnext_moldova_banking.git --branch v3
bench --site <site> install-app erpnext_moldova_banking
bench --site <site> migrate
```

Branch `v2` stays on the 2.3 line.

Open **Moldova Banking Settings** and configure the tabs you need (MAIB company credentials, Test/Production, Telegram bot token & chat id, etc.).

### Upgrade from v3.0.0

1. Update the app to branch `v3` (tag `v3.1.0`).
2. Run `bench --site <site> migrate`.

No schema change. Statement fetch now asks MAIB for the account list before each request, splits periods longer than 31 days, and can load card-account statements.

### Upgrade from v2.3.0

1. Update the app to branch `v3` (tag `v3.0.0`).
2. Run `bench --site <site> migrate`.

Migrate fills `transaction_id` on MAIB bank transactions already in the system by reading the statement at the actual execution date. After that, statement sync requests the operational date, the same date as the maib business statement file. Dates already stored on Bank Transaction are left as they are. If the bank cannot be reached during migrate, the next successful statement sync writes the missing ids and does not create a second copy.

### Upgrade from v2.0.0

1. Update the app to tag `v2.1.0` (or `master` / `v2`).
2. Run `bench --site <site> migrate`.

Migrate adds Shareholder and Employee IDNO settings, creates **Tax ID** on those doctypes when missing, and extends Bank Payment Instruction with those party types.

### Upgrade from v1.0.0

1. Update the app to `v2` (or `master`).
2. Run `bench --site <site> migrate`.

Migrate adds MAIB/BPI schema and runs a single patch that removes v1 **POS Clearing Rule** and the orphan **ERPNext Moldova Banking** module. There is no Payment Order field migration: v1 never had MAIB custom fields on Payment Order.

### Tests

Use a **dedicated test site and database** only. Do not run tests against development, staging, production, or any site that holds user data.

```bash
bench --site <dedicated-test-site> run-tests --app erpnext_moldova_banking
```

### Contributing

This app uses `pre-commit` for code formatting and linting. Please [install pre-commit](https://pre-commit.com/#installation) and enable it for this repository:

```bash
cd apps/erpnext_moldova_banking
pre-commit install
```

Pre-commit is configured to use:

- ruff
- eslint
- prettier
- pyupgrade

### CI

GitHub Actions workflows (when configured):

- **CI**: installs the app and runs unit tests
- **Linters**: Frappe Semgrep Rules and pip-audit on pull requests

### License

mit
