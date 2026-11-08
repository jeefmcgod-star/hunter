# MongoDB migration status

Hunter currently uses SQLite directly in its runtime modules. This staged
migration begins with a repeatable data import; it does not switch runtime
reads or writes to MongoDB.

## Current preparation

- `pymongo` is now a runtime dependency.
- `.env.example` defines `MONGODB_URI` and `MONGODB_DATABASE_NAME`.
- `scripts/migrate_sqlite_to_mongodb.py` inventories the three SQLite stores
  and, when explicitly passed `--apply`, copies their rows to isolated
  `sqlite_import__*` collections in the Atlas databases. It preserves SQLite
  column values and assigns deterministic MongoDB `_id` values. It does not
  delete or modify SQLite data.
- Import mode acquires Hunter's service locks first, so it refuses to run while
  the supervisor, collector, Discord bot, or RugCheck worker is active.

## Runbook for the import phase

1. Stop Hunter cleanly and confirm no services hold their runtime locks.
2. Set `MONGODB_URI` and `MONGODB_DATABASE_NAME` in the private `.env` file.
3. Run `python scripts/migrate_sqlite_to_mongodb.py` to inspect source tables
   and row counts. This mode does not connect to Atlas or copy data.
4. Run `python scripts/migrate_sqlite_to_mongodb.py --apply` to import and
   verify row counts. The importer writes only to staging collections named
   `sqlite_import__<table>` and keeps every SQLite file intact.

If Atlas resolves but the importer reports a TLS handshake failure, first add
the machine's current public IP as a `/32` entry in Atlas **Security > Network
Access** and wait for the entry to become **Active**. Do not use `0.0.0.0/0` as
a permanent workaround. If the entry is active, check whether a VPN, proxy,
firewall, or antivirus is intercepting TLS. The importer reports this as a
preflight connection error and does not start copying rows until the Atlas ping
succeeds.

## Runtime migration still required

The application has roughly 533 SQL execution call sites across 18 modules
and 66 tables across the three stores. Runtime conversion is not complete:
SQLite joins, conditional updates, write transactions, worker leases, quota
reservations, and JSON/date expressions must be rewritten as MongoDB queries
and aggregation/update operations. Atlas transactions and indexes must be
designed for the callout, migration-event, and quota workflows before the
runtime backend can be switched. Do not treat a successful staging import as
an application cutover.
