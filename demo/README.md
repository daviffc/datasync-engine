# Demo data

Everything in this folder is **fictitious** and exists only to exercise the engine locally:
names, e-mails, products and orders were invented, and e-mail addresses use the reserved
`example.com` domain.

| Path | Used by |
|------|---------|
| `pipelines/*.yml` | pipelines seeded at startup (`DATASYNC_PIPELINES_SEED_DIR`) |
| `fake-api/mappings/` | WireMock stubs that play a paginated customers API, including one `429` with `Retry-After` |
| `data/orders.csv` | CSV source, with two deliberately invalid rows |
| `postgres/01-demo-shop.sql` | `demo_shop.products`, a source table in the same PostgreSQL container |
| `smoke-test.sh` | waits for the seeded runs and prints what they did (used by CI) |
