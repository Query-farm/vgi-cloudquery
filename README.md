<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Every CloudQuery Source Plugin's Tables in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-cloudquery/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-cloudquery/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-cloudquery/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-cloudquery?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/cloudquery/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-cloudquery</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[CloudQuery](https://www.cloudquery.io) source plugins turn cloud and SaaS APIs (AWS,
GCP, GitHub, Kubernetes, Hacker News, ...) into tables, normally synced into a
destination database by the CloudQuery CLI. This worker hosts those plugins
**directly**: it starts each plugin binary, speaks the plugin protocol v3 (gRPC +
Apache Arrow) itself, and streams the plugin's record batches into DuckDB. There is no
CloudQuery CLI and no destination database.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/cloudquery/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'cloudquery' AS cloudquery (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-cloudquery'
);

-- A few rows of fixture_flaky
SELECT n FROM cloudquery.fixture.fixture_flaky LIMIT 10;

-- A few rows of fixture_item
SELECT id, name, category FROM cloudquery.fixture.fixture_item LIMIT 10;

-- A few rows of fixture_item_event
SELECT item_id, seq, kind
FROM cloudquery.fixture.fixture_item_event
LIMIT 10;
```

## Credentials

Put a plugin's credentials in a DuckDB secret. Its `SPEC` is the JSON or YAML of the
plugin's `spec:` block, deep-merged over the ATTACH `spec` at query time (a key set in
both is taken from the secret):

```sql
CREATE SECRET crowdstrike (TYPE cloudquery, PLUGIN 'crowdstrike',
    SPEC '{"client_id": "...", "client_secret": "..."}', SCOPE 'cloudquery://crowdstrike');
SELECT hostname, platform_name FROM cloudquery.crowdstrike.crowdstrike_falcon_hosts LIMIT 10;
```

- The worker looks the secret up in scope `cloudquery://<schema>`; give each plugin's
  secret that scope when you have more than one.
- `PLUGIN` names the schema or plugin the secret configures; a secret naming another
  plugin is ignored, so credentials never reach the wrong plugin.
- `SPEC` is redacted in `duckdb_secrets()` and never stored in scan state or logs.
- Cloud SDK credential chains (`~/.aws`, `AWS_PROFILE`, `GOOGLE_APPLICATION_CREDENTIALS`,
  `~/.kube/config`) work as they do under the CloudQuery CLI: plugins inherit the
  worker's environment.

`CREATE SECRET (TYPE cloudquery_hub, API_KEY '...', TEAM '...')` holds a CloudQuery API
key for `install_plugin` and for paid plugins.

## Documentation

- **[Orchard: Query Every CloudQuery Source Plugin's Tables](https://query.farm/products/orchard/connectors/cloudquery/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/cloudquery/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
