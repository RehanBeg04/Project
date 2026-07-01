# Credentials and environment variables

This project reads configuration from a `.env` file (see `app/config.py` — `Settings.model_config.env_file`). Set the following environment variables before running the app.

- **Application secrets (required)**:
  - `SECRET_KEY` — application secret, minimum 32 characters (used for internal crypto/configs)
  - `JWT_SECRET_KEY` — JWT signing secret, minimum 32 characters
  - `ENCRYPTION_KEY` — symmetric key used for any encryption in the app

- **PostgreSQL (required)**:
  - `POSTGRES_HOST` — DB host (e.g. `localhost` or RDS endpoint)
  - `POSTGRES_PORT` — DB port (default `5432`)
  - `POSTGRES_DB` — database name
  - `POSTGRES_USER` — database user
  - `POSTGRES_PASSWORD` — database password

- **Redis (optional but recommended)**:
  - `REDIS_HOST` (default `localhost`)
  - `REDIS_PORT` (default `6379`)
  - `REDIS_PASSWORD` (if your Redis requires a password)
  - `REDIS_DB` (default `0`)

- **LLM / embedding providers (required)**:
  - `OPENAI_API_KEY` — OpenAI API key (for embeddings)
  - `OPENAI_EMBEDDING_MODEL` — (optional) model name, default in config
  - `ANTHROPIC_API_KEY` — Anthropic API key (for Claude calls)

- **Databricks (one of the following auth methods required for Databricks integration)**:

  Option A — Personal Access Token (PAT):
  - `DATABRICKS_HOST` — Databricks workspace host (e.g. `https://<workspace>.cloud.databricks.com`)
  - `DATABRICKS_HTTP_PATH` — SQL Warehouse HTTP path
  - `DATABRICKS_PAT_TOKEN` — Personal Access Token

  Option B — Service Principal / OAuth (recommended for prod):
  - `DATABRICKS_HOST` — Databricks account/workspace host
  - `DATABRICKS_HTTP_PATH` — SQL Warehouse HTTP path
  - `DATABRICKS_SP_CLIENT_ID` — Service principal client id
  - `DATABRICKS_SP_CLIENT_SECRET` — Service principal client secret
  - `DATABRICKS_SP_TENANT_ID` — Azure tenant id (if using Azure Databricks)
  - `DATABRICKS_ACCOUNT_ID` — (for account-level SDK calls; optional in some flows)

  Notes:
  - For simple queries use a PAT. Create a PAT in the Databricks user settings and paste into `DATABRICKS_PAT_TOKEN`.
  - For production, create a service principal / application and grant it the minimal permissions for catalog and SQL access.
  - Ensure `DATABRICKS_HTTP_PATH` points to a running SQL Warehouse (Databricks SQL) HTTP path.

- **Other configuration**:
  - `DATABRICKS_CATALOG` / `DATABRICKS_SCHEMA` — defaults may be required depending on crawler usage
  - `LOG_LEVEL` — optionally set log level (e.g. `INFO`, `DEBUG`)

- **Optional third-party**:
  - `OTEL_ENDPOINT` / `OTEL_ENABLED` — if using OpenTelemetry

# How to populate `.env`
Copy the file and set values, for example:

```
SECRET_KEY=replace-with-32+chars
JWT_SECRET_KEY=replace-with-32+chars
ENCRYPTION_KEY=replace-with-32+chars
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=context_os
POSTGRES_USER=context_os_user
POSTGRES_PASSWORD=supersecret
REDIS_HOST=localhost
REDIS_PORT=6379
OPENAI_API_KEY=sk-...
ANTHROPIC_API_KEY=sk-...
DATABRICKS_HOST=https://your-workspace.cloud.databricks.com
DATABRICKS_HTTP_PATH=sql/protocolv1/o/123456789/0123-456789-abcde
DATABRICKS_PAT_TOKEN=dapi...
```

# Where to get each credential
- PostgreSQL: from your DB administrator or cloud provider (RDS, Azure Database, etc.).
- Redis: from your cache provider or local Redis installation.
- OpenAI: https://platform.openai.com/
- Anthropic: https://console.anthropic.com/
- Databricks PAT: User settings → Access tokens in Databricks UI.
- Databricks Service Principal: follow Databricks documentation for creating a service principal / app and granting workspace permissions.

If you want, I can generate a `.env.sample` with placeholders.
