from __future__ import annotations

import os
import yaml
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class SnowflakeAccountConfig:
    warehouse: str
    role: str
    query_timeout_seconds: int = 3600


@dataclass
class PolarisConfig:
    cspl_catalog: str
    cfspl_catalog: str
    capl_catalog: str = "DP_POLARIS_CAPL"
    catalog_map: dict = field(default_factory=dict)
    rest_uri: str = field(default_factory=lambda: os.environ.get("POLARIS_REST_URI", ""))
    credential: str = field(default_factory=lambda: os.environ.get("POLARIS_CREDENTIAL", ""))
    warehouse: str = field(default_factory=lambda: os.environ.get("POLARIS_WAREHOUSE", ""))

    def resolve_catalog(self, destination_catalog: str) -> str:
        """Map DESTINATION_CATALOG value from mapping table to Snowflake catalog integration name."""
        key = (destination_catalog or "").lower()
        if key in self.catalog_map:
            return self.catalog_map[key]
        # Fallback: account-based lookup for backwards compatibility
        if key == "cspl":
            return self.cspl_catalog
        if key == "cfspl":
            return self.cfspl_catalog
        if key == "capl":
            return self.capl_catalog
        return destination_catalog


@dataclass
class ThresholdsConfig:
    min_iceberg_coverage_pct: float = 95.0
    smoke_test_min_rows: int = 1


@dataclass
class InventoryColumnConfig:
    source_db_col: str = "DATABASE_NAME"
    source_schema_col: str = "SCHEMA_NAME"
    source_table_col: str = "TABLE_NAME"
    iceberg_namespace_col: str = "DESTINATION_NAMESPACE"
    iceberg_table_col: str = "DESTINATION_TABLENAME"
    polaris_catalog_integration_col: str = "POLARIS_CATALOG_INTEGRATION"
    polaris_catalog_uri_col: str = "POLARIS_CATALOG_URI"
    etl_source_col: str = "ETL_SOURCE"
    primary_key_col: str = "PRIMARY_KEY"
    refresh_strategy_col: str = "PRIMARY_REFRESH_STRATEGY"
    account_col: str = "ACCOUNT"
    inventory_table: str = "SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.snowflake_migrated_tables_final_mapping"


@dataclass
class GapFillConfig:
    history_mode_schema_prefixes: list[str] = field(default_factory=list)


@dataclass
class PipelineConfig:
    concurrency: int = 8
    dry_run: bool = False
    skip_data_gap: bool = False
    force_duckdb_fallback: bool = False
    checkpoint_path: str = "checkpoints/checkpoint.db"


@dataclass
class MigrationConfig:
    pipeline: PipelineConfig
    snowflake_cspl: SnowflakeAccountConfig
    snowflake_cfspl: SnowflakeAccountConfig
    snowflake_capl: SnowflakeAccountConfig
    polaris: PolarisConfig
    thresholds: ThresholdsConfig
    inventory: InventoryColumnConfig
    gap_fill: GapFillConfig = field(default_factory=GapFillConfig)

    # Directory containing {account}_admin_creds.json files (relative to CWD or absolute)
    creds_dir: str = "."

    # AWS (for DuckDB fallback Iceberg reads)
    aws_region: str = field(default_factory=lambda: os.environ.get("AWS_REGION", "ap-south-1"))
    aws_access_key_id: str = field(default_factory=lambda: os.environ.get("AWS_ACCESS_KEY_ID", ""))
    aws_secret_access_key: str = field(default_factory=lambda: os.environ.get("AWS_SECRET_ACCESS_KEY", ""))

    def snowflake_cfg_for(self, account: str) -> SnowflakeAccountConfig:
        if account.upper() == "CSPL":
            return self.snowflake_cspl
        if account.upper() == "CFSPL":
            return self.snowflake_cfspl
        if account.upper() == "CAPL":
            return self.snowflake_capl
        raise ValueError(f"Unknown account: {account}")


def load_config(path: str | Path = "config/settings.yaml", overrides: dict | None = None) -> MigrationConfig:
    with open(path) as f:
        raw = yaml.safe_load(f)

    if overrides:
        _deep_merge(raw, overrides)

    pipeline = PipelineConfig(**raw.get("pipeline", {}))
    snf = raw.get("snowflake", {})
    cspl = SnowflakeAccountConfig(**snf.get("cspl", {}))
    cfspl = SnowflakeAccountConfig(**snf.get("cfspl", {}))
    capl = SnowflakeAccountConfig(**snf.get("capl", {}))
    polaris = PolarisConfig(**raw.get("polaris", {}))
    thresholds = ThresholdsConfig(**raw.get("thresholds", {}))
    inventory = InventoryColumnConfig(**raw.get("inventory", {}))
    gap_fill = GapFillConfig(**raw.get("gap_fill", {}))

    return MigrationConfig(
        pipeline=pipeline,
        snowflake_cspl=cspl,
        snowflake_cfspl=cfspl,
        snowflake_capl=capl,
        polaris=polaris,
        thresholds=thresholds,
        inventory=inventory,
        gap_fill=gap_fill,
        creds_dir=raw.get("creds_dir", "."),
    )


def _deep_merge(base: dict, override: dict) -> None:
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(base.get(k), dict):
            _deep_merge(base[k], v)
        else:
            base[k] = v
