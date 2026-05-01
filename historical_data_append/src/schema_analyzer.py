from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .connections import run_query

# Fivetran metadata columns — excluded from source column set; handled separately
FIVETRAN_META = {"_fivetran_deleted", "_fivetran_synced", "_fivetran_id", "_fivetran_index"}

# Iceberg metadata columns added by Supermetal/DLT Hub
ICEBERG_META = {"_sm_deleted", "_sm_version"}

# Type family normalization: map both sides to a canonical family for compatibility check
_FAMILY = {
    # Snowflake → family
    "NUMBER": "NUMERIC", "DECIMAL": "NUMERIC", "NUMERIC": "NUMERIC",
    "INT": "NUMERIC", "INTEGER": "NUMERIC", "BIGINT": "NUMERIC",
    "SMALLINT": "NUMERIC", "TINYINT": "NUMERIC", "BYTEINT": "NUMERIC",
    "FLOAT": "FLOAT", "FLOAT4": "FLOAT", "FLOAT8": "FLOAT",
    "DOUBLE": "FLOAT", "DOUBLE PRECISION": "FLOAT", "REAL": "FLOAT",
    "TEXT": "STRING", "VARCHAR": "STRING", "CHAR": "STRING",
    "CHARACTER": "STRING", "STRING": "STRING", "NVARCHAR": "STRING",
    "NCHAR": "STRING", "NVARCHAR2": "STRING", "CHAR VARYING": "STRING",
    "NCHAR VARYING": "STRING",
    "BINARY": "BINARY", "VARBINARY": "BINARY",
    "BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN",
    "DATE": "DATE",
    "DATETIME": "TIMESTAMP", "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMP_LTZ": "TIMESTAMP", "TIMESTAMP_NTZ": "TIMESTAMP",
    "TIMESTAMP_TZ": "TIMESTAMP",
    "TIME": "TIME",
    "VARIANT": "SEMI", "OBJECT": "SEMI", "ARRAY": "SEMI",
    "GEOGRAPHY": "GEO", "GEOMETRY": "GEO",
    # Iceberg / Spark types
    "LONG": "NUMERIC", "SHORT": "NUMERIC",
    "STRUCT": "SEMI", "MAP": "SEMI",
    "TIMESTAMPTZ": "TIMESTAMP", "TIMESTAMPNTZ": "TIMESTAMP",
}


def _family(dtype: str) -> str:
    return _FAMILY.get(dtype.upper().split("(")[0].strip(), dtype.upper())


@dataclass
class ColumnInfo:
    name: str
    data_type: str
    is_nullable: bool = True
    precision: Optional[int] = None
    scale: Optional[int] = None

    @property
    def family(self) -> str:
        return _family(self.data_type)


@dataclass
class MappedColumn:
    name: str
    sf_type: str
    ice_type: str
    needs_cast: bool
    cast_expr: str    # expression to use in SELECT list (for view DDL)
    insert_expr: str  # expression to use when writing SF→Iceberg (gap fill)


@dataclass
class ColumnMapping:
    matched: list[MappedColumn] = field(default_factory=list)
    sf_only: list[ColumnInfo] = field(default_factory=list)    # Fivetran meta (expected)
    ice_only: list[ColumnInfo] = field(default_factory=list)   # Iceberg meta (expected)
    type_conflicts: list[tuple[str, str, str]] = field(default_factory=list)  # (col, sf_type, ice_type)

    def view_select_list(self) -> str:
        parts = []
        for col in self.matched:
            parts.append(f"    {col.cast_expr}")
        # Translate Iceberg metadata back to Fivetran names for view consumers
        parts.append(
            "    CASE WHEN _sm_deleted = 1 THEN TRUE ELSE FALSE END AS _fivetran_deleted"
        )
        # _sm_version is nanoseconds — divide by 1e9 to get epoch seconds for TO_TIMESTAMP_TZ
        parts.append(
            "    TO_TIMESTAMP_TZ(_sm_version / 1000000000.0) AS _fivetran_synced"
        )
        return ",\n".join(parts)

    def iceberg_insert_cols(self) -> str:
        cols = [c.name for c in self.matched] + ["_sm_deleted", "_sm_version"]
        return ", ".join(cols)

    def snowflake_select_for_insert(self) -> str:
        parts = [f"    {c.insert_expr}" for c in self.matched]
        parts.append("    CASE WHEN _fivetran_deleted THEN 1 ELSE 0 END AS _sm_deleted")
        # Supermetal stores _sm_version in nanoseconds
        parts.append("    DATE_PART('epoch_millisecond', _fivetran_synced) * 1000000 AS _sm_version")
        return ",\n".join(parts)


class SchemaAnalyzer:
    def get_sf_columns(self, conn, db: str, schema: str, table: str) -> list[ColumnInfo]:
        sql = f"""
        SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, NUMERIC_PRECISION, NUMERIC_SCALE
        FROM {db}.INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
        ORDER BY ORDINAL_POSITION
        """
        rows = run_query(conn, sql, (schema.upper(), table.upper()))
        return [
            ColumnInfo(
                name=r["COLUMN_NAME"],
                data_type=r["DATA_TYPE"],
                is_nullable=(r["IS_NULLABLE"] == "YES"),
                precision=r.get("NUMERIC_PRECISION"),
                scale=r.get("NUMERIC_SCALE"),
            )
            for r in rows
        ]

    def get_ice_columns(self, conn, catalog: str, namespace: str, table: str) -> list[ColumnInfo]:
        sql = f"""
        SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, NUMERIC_PRECISION, NUMERIC_SCALE
        FROM {catalog}.INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
        ORDER BY ORDINAL_POSITION
        """
        # Polaris INFORMATION_SCHEMA stores names in lowercase (case-sensitive) — do NOT upper()
        rows = run_query(conn, sql, (namespace.lower(), table.lower()))
        return [
            ColumnInfo(
                name=r["COLUMN_NAME"],
                data_type=r["DATA_TYPE"],
                is_nullable=(r["IS_NULLABLE"] == "YES"),
                precision=r.get("NUMERIC_PRECISION"),
                scale=r.get("NUMERIC_SCALE"),
            )
            for r in rows
        ]

    def compare(self, sf_cols: list[ColumnInfo], ice_cols: list[ColumnInfo]) -> ColumnMapping:
        sf_map = {c.name.lower(): c for c in sf_cols if c.name.lower() not in FIVETRAN_META}
        ice_map = {c.name.lower(): c for c in ice_cols if c.name.lower() not in ICEBERG_META}

        mapping = ColumnMapping()

        # Columns in Fivetran but not Iceberg
        mapping.sf_only = [c for c in sf_cols if c.name.lower() in FIVETRAN_META]

        # Columns in Iceberg but not Snowflake
        mapping.ice_only = [c for c in ice_cols if c.name.lower() in ICEBERG_META]

        for name, sf_col in sf_map.items():
            if name not in ice_map:
                # Column in Snowflake but not Iceberg (non-meta) — skip, log
                continue
            ice_col = ice_map[name]
            cast_expr, insert_expr, needs_cast, conflict = self._resolve_cast(sf_col, ice_col)
            if conflict:
                mapping.type_conflicts.append((name, sf_col.data_type, ice_col.data_type))
            mapping.matched.append(MappedColumn(
                name=name,
                sf_type=sf_col.data_type,
                ice_type=ice_col.data_type,
                needs_cast=needs_cast,
                cast_expr=cast_expr,
                insert_expr=insert_expr,
            ))

        return mapping

    def _resolve_cast(
        self, sf: ColumnInfo, ice: ColumnInfo
    ) -> tuple[str, str, bool, bool]:
        sf_fam = sf.family
        ice_fam = ice.family
        name = sf.name.lower()

        if sf_fam == ice_fam:
            # Same family — no cast needed in either direction
            return name, name, False, False

        # Boolean in SF → TINYINT/INT in Iceberg (e.g. _fivetran_deleted handled separately but other booleans too)
        if sf_fam == "BOOLEAN" and ice_fam == "NUMERIC":
            return (
                f"CASE WHEN {name} = 1 THEN TRUE ELSE FALSE END AS {name}",
                f"CASE WHEN {name} THEN 1 ELSE 0 END AS {name}",
                True, False,
            )

        # NUMERIC widening/narrowing
        if sf_fam == "NUMERIC" and ice_fam == "NUMERIC":
            return name, name, False, False

        # TIMESTAMP variants
        if sf_fam == "TIMESTAMP" and ice_fam == "TIMESTAMP":
            return name, name, False, False

        # STRING variants
        if sf_fam == "STRING" and ice_fam == "STRING":
            return name, name, False, False

        # VARIANT in Snowflake ↔ TEXT in Iceberg (common JSON column pattern)
        if sf_fam == "SEMI" and ice_fam == "STRING":
            return (
                f"TRY_PARSE_JSON({name}) AS {name}",  # view: Iceberg TEXT → Snowflake VARIANT
                f"TO_VARCHAR({name}) AS {name}",       # insert: Snowflake VARIANT → Iceberg TEXT
                True, True,
            )
        if sf_fam == "STRING" and ice_fam == "SEMI":
            return (
                f"TO_VARCHAR({name}) AS {name}",       # view: Iceberg VARIANT → Snowflake TEXT
                f"TRY_PARSE_JSON({name}) AS {name}",  # insert: Snowflake TEXT → Iceberg VARIANT
                True, True,
            )

        # Incompatible families — emit explicit CAST and flag
        return (
            f"TRY_CAST({name} AS {sf.data_type}) AS {name}",
            f"TRY_CAST({name} AS {ice.data_type}) AS {name}",
            True, True,
        )
