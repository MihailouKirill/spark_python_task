# Pagila Spark Analytics Pipeline

A modular PySpark batch analytics pipeline built on the **Pagila** PostgreSQL sample database. The project follows a Ports & Adapters (Hexagonal) structure with dependency injection, pure PySpark DataFrame transformations (no SQL strings), and containerized execution via Docker Compose.

## Architecture Overview

- **`ports/`** (`ConnectionPort`, `ReaderPort`, `WriterPort`): Interfaces decoupling domain orchestration from Spark, JDBC, and output implementations.
- **`adapters/`**:
  - `adapters/database/` (`SparkSessionFactory`): Context manager that creates a `SparkSession`, attaches the PostgreSQL JDBC driver JAR (`config/jars/postgresql-42.7.4.jar`), and manages lifecycle cleanup.
  - `adapters/reader/` (`ReadTable`): Reads PostgreSQL tables via JDBC into PySpark DataFrames using `Settings`.
  - `adapters/writer/` (`ConsoleWriter`): Outputs resulting DataFrames to standard output (`stdout`).
- **`analytics/`**: Pure PySpark DataFrame transformation functions grouped by domain (`actors.py`, `cities.py`, `films.py`):
  - `number_of_movies_in_each_category`: Film count per category sorted descending.
  - `highest_payed_category`: Movie category with the highest total payment amount.
  - `names_of_movies_not_in_inventory`: Films absent from the `inventory` table.
  - `top_10_richest_actors`: Top 10 actors ranked by total rental payment revenue descending.
  - `top_3_children_actors`: Top actors by film count in the `Children` category, preserving ties.
  - `active_inactive_in_cities`: Active (`active = 1`) and inactive customer counts per city, sorted by inactive customers descending.
  - `rent_most_cities_special_names`: Top category by total rental hours for cities starting with `a` and for cities containing `-` (linked via `customer.address_id`).
- **`pipeline.py`** (`run_analytics`): Logs pipeline steps, loads required tables, caches reused DataFrames (`rental`, `payment`, `inventory`, `film_category`, `category`), executes all seven analytics reports, and unpersists cached DataFrames in a `finally` block.
- **`bootstrap.py`** (`bootstrap`): Composition root that configures console logging, instantiates `Settings`, `SparkSessionFactory`, `ReadTable`, and `ConsoleWriter`, applies Spark runtime settings (such as shuffle partitions), and runs `run_analytics`.
- **`main.py`**: Entry point invoking `bootstrap()`.
- **`config/`**: Pydantic settings (`Settings`), `.env` / `.env.example`, and JDBC driver JARs (`config/jars/`).

## Prerequisites

1. **Docker & Docker Compose** (recommended): For reproducible containerized execution of PostgreSQL 17 (`pgvector/pgvector:0.8.7-pg17`) and the `spark-analytics` service.
2. **Local Python & Java (optional, for running outside Docker)**:
   - Python `3.11` and [`uv`](https://docs.astral.sh/uv/)
   - Java `17` JRE/JDK
   - PostgreSQL JDBC driver at `config/jars/postgresql-42.7.4.jar`
3. **Windows note**: When running locally on Windows, Spark may emit informational warnings about `HADOOP_HOME` or `winutils.exe`. These do not block JDBC reads from PostgreSQL.

## Database Initialization

The repository includes the Pagila initialization scripts in `./pagila/` (`01-schema.sql` and `02-data.sql`). When `pagila_postgres` starts with a fresh `pgdata` volume, PostgreSQL automatically mounts `./pagila` into `/docker-entrypoint-initdb.d`, applies the schema, and populates all tables before `spark-analytics` runs.

## Environment Configuration

`Settings` in `config/config.py` uses `pydantic-settings` to load configuration from environment variables or `config/.env`.

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `DB_URL` | No | `jdbc:postgresql://localhost:5433/pagila` | JDBC URL (`localhost:5433` from host; `postgres:5432` inside Docker Compose) |
| `DB_USER` | No | `postgres` | PostgreSQL username |
| `DB_PASSWORD` | No | `123456` | PostgreSQL password |
| `DB_DRIVER` | No | `org.postgresql.Driver` | JDBC driver class name |

For local host execution, copy `config/.env.example` to `config/.env` and ensure `DB_URL` points to `localhost:5433` (matching the `5433:5432` host port mapping in `docker-compose.yml`). Inside Docker Compose, `spark-analytics` receives `DB_URL=jdbc:postgresql://postgres:5432/pagila` via service environment variables.

## Running with Docker Compose

Build and start PostgreSQL (with automatic Pagila schema and data initialization) and run the analytics job:

docker compose up -d --build

View analytics output and logs (results are printed to container `stdout`):

docker compose logs -f spark-analytics

Re-run only the analytics service after code changes:

docker compose up --build spark-analytics

Reset containers, volumes, and re-initialize Pagila from scratch:

docker compose down -v
docker compose up -d --build

## Running Locally with `uv`

Ensure PostgreSQL is running (for example, `docker compose up -d postgres`) and `config/.env` uses `localhost:5433`, then run:

uv sync
uv run python main.py

## Repository Hygiene

Keep local virtual environments, caches, build artifacts, and local `.env` out of version control via `.gitignore`, and exclude unnecessary build-context files via `.dockerignore`.