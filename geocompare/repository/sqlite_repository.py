import hashlib
import heapq
import json
import logging
import math
import re
import sqlite3
import zlib
from datetime import datetime, timezone
from pathlib import Path

from rapidfuzz import fuzz

from geocompare.models.research import (
    PUBLIC_RESEARCH_KEYS,
    public_dataset_metadata,
    public_research_snapshot,
)
from geocompare.repository.base import DataRepository
from geocompare.repository.serialization import dump_payload, load_payload

CURRENT_SCHEMA_VERSION = 1
_COMPRESSED_PAYLOAD_PREFIX = b"Z1:"


class SQLiteRepository(DataRepository):
    """Data repository backed by a SQLite file."""

    CURRENT_SCHEMA_VERSION = CURRENT_SCHEMA_VERSION

    def __init__(self, path):
        self.path = Path(path)
        self.logger = logging.getLogger(__name__)

    @property
    def name(self):
        return f"sqlite:{self.path}"

    def _connect(self):
        return sqlite3.connect(str(self.path))

    def _connect_readonly(self):
        return sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)

    def _read_public_dataset(self, conn):
        # Legacy SQLite products have no provenance side table. Reading metadata
        # must not create a database or load/decompress the canonical payload.
        if not self._table_columns(conn, "public_dataset_metadata"):
            return public_dataset_metadata()
        row = conn.execute("SELECT metadata FROM public_dataset_metadata WHERE id = 1").fetchone()
        if row is None:
            return public_dataset_metadata()
        metadata = json.loads(row[0])
        if not isinstance(metadata, dict):
            return public_dataset_metadata()
        return public_dataset_metadata(
            metadata,
            research_available=metadata.get("research_available") is True,
            family_income_available=metadata.get("family_income_available") is True,
        )

    def get_public_dataset(self):
        if not self.path.is_file():
            return public_dataset_metadata()
        conn = self._connect_readonly()
        try:
            return self._read_public_dataset(conn)
        finally:
            conn.close()

    def _write_public_research(self, conn, data_products):
        # An additive, optional side table leaves old readers and legacy files
        # usable. Write it in the same transaction as the profile data.
        profiles = data_products.get("demographicprofiles", [])
        available = bool(profiles) and all(
            isinstance(getattr(profile, "public_research_identity", None), dict)
            and isinstance(getattr(profile, "public_research_metrics", None), dict)
            for profile in profiles
        )
        family_available = available and any(
            "median_family_income" in profile.public_research_metrics for profile in profiles
        )
        metadata = public_dataset_metadata(
            data_products.get("dataset_provenance"),
            research_available=available,
            family_income_available=family_available,
        )
        conn.execute("""
            CREATE TABLE IF NOT EXISTS public_dataset_metadata (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                metadata TEXT NOT NULL
            )
            """)
        conn.execute(
            "INSERT OR REPLACE INTO public_dataset_metadata (id, metadata) VALUES (1, ?)",
            (json.dumps(metadata),),
        )
        conn.execute("DROP TABLE IF EXISTS public_research_rows")
        metric_columns = ", ".join(f"{key} REAL" for key in PUBLIC_RESEARCH_KEYS)
        conn.execute(f"""
            CREATE TABLE public_research_rows (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                geoid TEXT NOT NULL,
                state TEXT NOT NULL,
                sumlevel TEXT NOT NULL,
                {metric_columns}
            )
            """)
        if available:
            placeholders = ", ".join("?" for _ in range(4 + len(PUBLIC_RESEARCH_KEYS)))

            def records():
                for profile in profiles:
                    identity = profile.public_research_identity
                    metrics = public_research_snapshot(profile.public_research_metrics)
                    yield [
                        str(identity.get(key) or "")
                        for key in ("name", "geoid", "state", "sumlevel")
                    ] + [metrics.get(key) for key in PUBLIC_RESEARCH_KEYS]

            conn.executemany(
                f"INSERT INTO public_research_rows "
                f"(name, geoid, state, sumlevel, {', '.join(PUBLIC_RESEARCH_KEYS)}) "
                f"VALUES ({placeholders})",
                records(),
            )
            conn.execute(
                "CREATE INDEX idx_public_research_scope ON public_research_rows (sumlevel, state)"
            )

    def query_public_research(self, sumlevel, state, limit):
        """Read a bounded complete scope and its provenance from one snapshot."""
        if not self.path.is_file():
            return public_dataset_metadata(), []
        conn = self._connect_readonly()
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("BEGIN")
            metadata = self._read_public_dataset(conn)
            if not metadata["research_available"]:
                return metadata, []
            query = "SELECT * FROM public_research_rows WHERE sumlevel = ?"
            params = [sumlevel]
            if state:
                query += " AND state = ?"
                params.append(state)
            query += " ORDER BY name, geoid, id LIMIT ?"
            params.append(limit + 1)
            return metadata, [dict(row) for row in conn.execute(query, params)]
        finally:
            conn.close()

    def _progress(self, progress_callback, message):
        if progress_callback is not None:
            progress_callback(message)

    def _initialize(self, conn):
        conn.execute("""
            CREATE TABLE IF NOT EXISTS schema_version (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                version INTEGER NOT NULL
            )
            """)
        row = conn.execute("SELECT version FROM schema_version WHERE id = 1").fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO schema_version (id, version) VALUES (1, ?)",
                (self.CURRENT_SCHEMA_VERSION,),
            )
        else:
            current = int(row[0])
            if current > self.CURRENT_SCHEMA_VERSION:
                raise RuntimeError(
                    f"unsupported sqlite schema version {current}; "
                    f"max supported is {self.CURRENT_SCHEMA_VERSION}"
                )
            if current < self.CURRENT_SCHEMA_VERSION:
                self._migrate_schema(conn, current, self.CURRENT_SCHEMA_VERSION)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS data_products (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                payload BLOB NOT NULL,
                updated_at TEXT NOT NULL
            )
            """)

    def _migrate_schema(self, conn, from_version, to_version):
        # Migrations are intentionally explicit and step-based to keep
        # upgrades deterministic as the storage model evolves.
        version = from_version
        while version < to_version:
            next_version = version + 1
            self.logger.info(
                "migrating sqlite schema from v%s to v%s",
                version,
                next_version,
            )
            conn.execute(
                "UPDATE schema_version SET version = ? WHERE id = 1",
                (next_version,),
            )
            version = next_version

    def _is_numeric(self, value):
        return isinstance(value, (int, float))

    def _normalize_value(self, value):
        if value is None:
            return None
        if self._is_numeric(value) and math.isnan(value):
            return None
        return value

    def _sql_operator(self, operator_key):
        mapping = {
            "gt": ">",
            "gteq": ">=",
            "eq": "=",
            "lteq": "<=",
            "lt": "<",
        }
        op = mapping.get(operator_key)
        if op is None:
            raise RuntimeError(f"unsupported operator for SQL filter: {operator_key}")
        return op

    def _table_columns(self, conn, table_name):
        rows = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
        return {row[1] for row in rows}

    def _ensure_column(self, conn, table_name, column_name):
        columns = self._table_columns(conn, table_name)
        if column_name not in columns:
            raise RuntimeError(f"column not found for {table_name}: {column_name}")

    def _index_name_for_column(self, column_name):
        digest = hashlib.sha1(column_name.encode("utf-8")).hexdigest()[:10]
        return f"idx_dp_comp_{digest}"

    def _ensure_order_index(self, conn, column_name):
        # Ranking requests must not create indexes on demand in the live path.
        # On large SQLite files that can dominate the whole request and lead to
        # timeouts or 502s. We still validate the column exists here so callers
        # fail fast on bad metric names, but leave index creation to build-time
        # database generation.
        self._ensure_column(conn, "demographic_profiles", column_name)

    def _build_profile_where_sql(
        self,
        conn,
        universe_sl=None,
        universe_sls=None,
        group_sl=None,
        group=None,
        county_geoid=None,
        geofilter_conditions=None,
        exclude_null_column=None,
        exclude_values=None,
    ):
        geofilter_conditions = geofilter_conditions or []
        exclude_values = exclude_values or []

        where = []
        params = []

        if exclude_null_column:
            self._ensure_column(conn, "demographic_profiles", exclude_null_column)
            where.append(f"{exclude_null_column} IS NOT NULL")

        if universe_sls:
            placeholders = ", ".join(["?"] * len(universe_sls))
            where.append(f"sumlevel IN ({placeholders})")
            params.extend(universe_sls)
        elif universe_sl:
            where.append("sumlevel = ?")
            params.append(universe_sl)

        if group_sl == "040":
            where.append("state = ?")
            params.append(group)
        elif group_sl == "860":
            where.append("name LIKE ?")
            params.append(f"ZCTA5 {group}%")
        elif group_sl == "050" and county_geoid:
            where.append("counties_geoids LIKE ?")
            params.append(f"%|{county_geoid}|%")

        for condition in geofilter_conditions:
            self._ensure_column(conn, "demographic_profiles", condition["column"])
            op = self._sql_operator(condition["operator"])
            where.append(f"{condition['column']} {op} ?")
            params.append(condition["value"])

        if exclude_null_column and exclude_values:
            placeholders = ", ".join(["?"] * len(exclude_values))
            where.append(f"{exclude_null_column} NOT IN ({placeholders})")
            params.extend(exclude_values)

        where_sql = "1 = 1" if not where else " AND ".join(where)
        return where_sql, params

    def _rebuild_profile_tables(self, conn, data_products, progress_callback=None):
        dps = data_products.get("demographicprofiles", [])
        gvs = data_products.get("geovectors", [])
        self._progress(
            progress_callback,
            f"SQLite rebuild: shaping profile tables ({len(dps):,} profiles, {len(gvs):,} GeoVectors)",
        )

        rc_keys = sorted({key for dp in dps for key in dp.rc.keys()})
        c_keys = sorted({key for dp in dps for key in dp.c.keys()})

        rc_columns = [f"rc_{key} REAL" for key in rc_keys]
        c_columns = [f"c_{key} REAL" for key in c_keys]

        conn.execute("DROP TABLE IF EXISTS demographic_profiles")
        conn.execute(f"""
            CREATE TABLE demographic_profiles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                geoid TEXT,
                sumlevel TEXT NOT NULL,
                state TEXT NOT NULL,
                counties_geoids TEXT NOT NULL,
                latitude REAL,
                longitude REAL,
                population REAL,
                payload BLOB NOT NULL
                {"," if (rc_columns or c_columns) else ""}
                {", ".join(rc_columns + c_columns)}
            )
            """)

        conn.execute("CREATE INDEX idx_dp_name ON demographic_profiles(name)")
        conn.execute("CREATE INDEX idx_dp_geoid ON demographic_profiles(geoid)")
        conn.execute("CREATE INDEX idx_dp_sumlevel ON demographic_profiles(sumlevel)")
        conn.execute("CREATE INDEX idx_dp_state ON demographic_profiles(state)")
        conn.execute("CREATE INDEX idx_dp_population ON demographic_profiles(population)")
        conn.execute("CREATE INDEX idx_dp_latlon ON demographic_profiles(latitude, longitude)")
        conn.execute("DROP TABLE IF EXISTS demographic_profiles_fts")
        conn.execute("""
            CREATE VIRTUAL TABLE demographic_profiles_fts USING fts5(
                profile_id UNINDEXED,
                name,
                canonical_name,
                geoid,
                counties_display,
                tokenize='unicode61'
            )
            """)

        column_names = (
            [
                "name",
                "geoid",
                "sumlevel",
                "state",
                "counties_geoids",
                "latitude",
                "longitude",
                "population",
                "payload",
            ]
            + [f"rc_{key}" for key in rc_keys]
            + [f"c_{key}" for key in c_keys]
        )

        placeholders = ", ".join(["?"] * len(column_names))
        insert_sql = (
            f'INSERT INTO demographic_profiles({", ".join(column_names)}) '
            f"VALUES ({placeholders})"
        )

        rows = []
        for dp in dps:
            counties_geoids = ""
            if getattr(dp, "counties", None):
                counties_geoids = f'|{"|".join(dp.counties)}|'

            row = [
                dp.name,
                getattr(dp, "geoid", None),
                dp.sumlevel,
                dp.state,
                counties_geoids,
                self._normalize_value(dp.rc.get("latitude")),
                self._normalize_value(dp.rc.get("longitude")),
                self._normalize_value(dp.rc.get("population")),
                dump_payload(dp),
            ]

            for key in rc_keys:
                row.append(self._normalize_value(dp.rc.get(key)))
            for key in c_keys:
                row.append(self._normalize_value(dp.c.get(key)))

            rows.append(row)

        if rows:
            self._progress(progress_callback, f"SQLite rebuild: writing {len(rows):,} profile rows")
            conn.executemany(insert_sql, rows)

        fts_rows = [
            (
                str(index + 1),
                dp.name,
                getattr(dp, "canonical_name", dp.name),
                getattr(dp, "geoid", "") or "",
                " ".join(getattr(dp, "counties_display", []) or []),
            )
            for index, dp in enumerate(dps)
        ]
        if fts_rows:
            self._progress(progress_callback, "SQLite rebuild: refreshing profile search index")
            conn.executemany(
                """
                INSERT INTO demographic_profiles_fts(profile_id, name, canonical_name, geoid, counties_display)
                VALUES (?, ?, ?, ?, ?)
                """,
                fts_rows,
            )

        conn.execute("DROP TABLE IF EXISTS geovectors")
        conn.execute("""
            CREATE TABLE geovectors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                sumlevel TEXT NOT NULL,
                state TEXT NOT NULL,
                counties_geoids TEXT NOT NULL,
                population REAL,
                payload BLOB NOT NULL
            )
            """)
        conn.execute("CREATE INDEX idx_gv_name ON geovectors(name)")
        conn.execute("CREATE INDEX idx_gv_sumlevel ON geovectors(sumlevel)")
        conn.execute("CREATE INDEX idx_gv_state ON geovectors(state)")
        conn.execute("CREATE INDEX idx_gv_population ON geovectors(population)")

        gv_rows = [
            (
                gv.name,
                gv.sumlevel,
                gv.state,
                f'|{"|".join(gv.counties)}|' if getattr(gv, "counties", None) else "",
                self._normalize_value(getattr(gv, "d", {}).get("population")),
                dump_payload(gv),
            )
            for gv in gvs
        ]
        if gv_rows:
            self._progress(
                progress_callback, f"SQLite rebuild: writing {len(gv_rows):,} GeoVector rows"
            )
            conn.executemany(
                """
                INSERT INTO geovectors(name, sumlevel, state, counties_geoids, population, payload)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                gv_rows,
            )

    def save_data_products(self, data_products, progress_callback=None):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._progress(progress_callback, "SQLite save: serializing data products")
        payload = dump_payload(data_products)
        self._progress(progress_callback, "SQLite save: compressing data products")
        payload = _COMPRESSED_PAYLOAD_PREFIX + zlib.compress(payload, level=6)
        updated_at = datetime.now(timezone.utc).isoformat()

        conn = self._connect()
        try:
            self._progress(progress_callback, "SQLite save: initializing schema")
            self._initialize(conn)
            self._progress(progress_callback, "SQLite save: writing canonical payload")
            conn.execute(
                """
                INSERT INTO data_products (id, payload, updated_at)
                VALUES (1, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    payload=excluded.payload,
                    updated_at=excluded.updated_at
                """,
                (payload, updated_at),
            )
            self._rebuild_profile_tables(conn, data_products, progress_callback=progress_callback)
            self._progress(progress_callback, "SQLite save: recording public research provenance")
            self._write_public_research(conn, data_products)
            self._progress(progress_callback, "SQLite save: committing changes")
            conn.commit()
        finally:
            conn.close()

    def load_data_products(self):
        if not self.path.exists():
            raise RuntimeError(f"data product file not found: {self.path}")

        conn = self._connect()
        try:
            self._initialize(conn)
            row = conn.execute("SELECT payload FROM data_products WHERE id = 1").fetchone()
        finally:
            conn.close()

        if row is None:
            raise RuntimeError(f"no data products found in sqlite file: {self.path}")

        try:
            payload = row[0]
            if isinstance(payload, (bytes, bytearray)) and payload.startswith(
                _COMPRESSED_PAYLOAD_PREFIX
            ):
                payload = zlib.decompress(payload[len(_COMPRESSED_PAYLOAD_PREFIX) :])
            return load_payload(payload)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
            raise RuntimeError(f"data product payload is corrupted or incompatible: {self.path}")
        except Exception as e:
            raise RuntimeError(f"unexpected error loading sqlite data products: {e!r}")

    def get_demographic_profile(self, display_label):
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT payload
                FROM demographic_profiles
                WHERE name = ?
                ORDER BY population DESC
                LIMIT 1
                """,
                (display_label,),
            ).fetchone()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while loading profile: {e!r}")
        finally:
            conn.close()

        if row is None:
            return None

        try:
            payload = row[0]
            if isinstance(payload, (bytes, bytearray)) and payload.startswith(
                _COMPRESSED_PAYLOAD_PREFIX
            ):
                payload = zlib.decompress(payload[len(_COMPRESSED_PAYLOAD_PREFIX) :])
            return load_payload(payload)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError, zlib.error):
            raise RuntimeError(f"profile payload is corrupted or incompatible: {self.path}")
        except Exception as e:
            raise RuntimeError(f"unexpected error loading sqlite profile: {e!r}")

    def get_demographic_profile_by_geoid(self, geoid):
        conn = self._connect()
        try:
            columns = self._table_columns(conn, "demographic_profiles")
            if "geoid" in columns:
                row = conn.execute(
                    """
                    SELECT payload
                    FROM demographic_profiles
                    WHERE geoid = ? OR geoid LIKE ?
                    ORDER BY population DESC
                    LIMIT 1
                    """,
                    (geoid, f"%US{geoid}"),
                ).fetchone()
            else:
                row = None
                for candidate in conn.execute("""
                    SELECT payload
                    FROM demographic_profiles
                    ORDER BY population DESC
                    """):
                    payload = candidate[0]
                    if isinstance(payload, (bytes, bytearray)) and payload.startswith(
                        _COMPRESSED_PAYLOAD_PREFIX
                    ):
                        payload = zlib.decompress(payload[len(_COMPRESSED_PAYLOAD_PREFIX) :])
                    profile = load_payload(payload)
                    candidate_geoid = getattr(profile, "geoid", None)
                    if candidate_geoid == geoid or str(candidate_geoid or "").endswith(str(geoid)):
                        row = candidate
                        break
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while loading profile by geoid: {e!r}")
        finally:
            conn.close()

        if row is None:
            return None

        try:
            payload = row[0]
            if isinstance(payload, (bytes, bytearray)) and payload.startswith(
                _COMPRESSED_PAYLOAD_PREFIX
            ):
                payload = zlib.decompress(payload[len(_COMPRESSED_PAYLOAD_PREFIX) :])
            return load_payload(payload)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError, zlib.error):
            raise RuntimeError(f"profile payload is corrupted or incompatible: {self.path}")
        except Exception as e:
            raise RuntimeError(f"unexpected error loading sqlite profile by geoid: {e!r}")

    def get_any_demographic_profile(self):
        conn = self._connect()
        try:
            row = conn.execute("""
                SELECT payload
                FROM demographic_profiles
                ORDER BY population DESC
                LIMIT 1
                """).fetchone()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while loading sample profile: {e!r}")
        finally:
            conn.close()

        if row is None:
            return None

        return load_payload(row[0])

    def get_geovector(self, display_label):
        conn = self._connect()
        try:
            columns = self._table_columns(conn, "geovectors")
            order_sql = "population DESC, id ASC" if "population" in columns else "id ASC"
            row = conn.execute(
                f"""
                SELECT payload
                FROM geovectors
                WHERE name = ?
                ORDER BY {order_sql}
                LIMIT 1
                """,
                (display_label,),
            ).fetchone()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while loading geovector: {e!r}")
        finally:
            conn.close()

        if row is None:
            return None

        try:
            return load_payload(row[0])
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
            raise RuntimeError(f"geovector payload is corrupted or incompatible: {self.path}")
        except Exception as e:
            raise RuntimeError(f"unexpected error loading sqlite geovector: {e!r}")

    def list_geovectors(
        self,
        universe_sl=None,
        universe_sls=None,
        group_sl=None,
        group=None,
        county_geoid=None,
    ):
        conn = self._connect()
        try:
            columns = self._table_columns(conn, "geovectors")
            where = []
            params = []

            if universe_sls:
                placeholders = ", ".join(["?"] * len(universe_sls))
                where.append(f"sumlevel IN ({placeholders})")
                params.extend(universe_sls)
            elif universe_sl:
                where.append("sumlevel = ?")
                params.append(universe_sl)

            if group_sl == "040":
                where.append("state = ?")
                params.append(group)

            county_sql_filter = group_sl == "050" and county_geoid and "counties_geoids" in columns
            if county_sql_filter:
                where.append("counties_geoids LIKE ?")
                params.append(f"%|{county_geoid}|%")

            where_sql = "1 = 1" if not where else " AND ".join(where)
            rows = conn.execute(
                f"""
                SELECT payload
                FROM geovectors
                WHERE {where_sql}
                """,
                params,
            ).fetchall()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while listing geovectors: {e!r}")
        finally:
            conn.close()

        geovectors = [load_payload(row[0]) for row in rows]

        if group_sl == "050" and county_geoid and not county_sql_filter:
            geovectors = [
                gv for gv in geovectors if county_geoid in (getattr(gv, "counties", None) or [])
            ]
        elif group_sl == "860":
            geovectors = [gv for gv in geovectors if gv.name.startswith(f"ZCTA5 {group}")]

        return geovectors

    def search_demographic_profiles(self, query, n):
        if n <= 0:
            return []

        raw_query = str(query or "").strip()
        tokens = [token for token in re.findall(r"[A-Za-z0-9]+", raw_query) if token]
        if not tokens:
            return []

        match_query = " ".join(f'"{token}"*' for token in tokens)

        conn = self._connect()
        try:
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
                ).fetchall()
            }

            if "demographic_profiles_fts" in tables:
                rows = conn.execute(
                    """
                    SELECT DISTINCT dp.name, dp.payload
                    FROM demographic_profiles_fts fts
                    JOIN demographic_profiles dp ON dp.id = CAST(fts.profile_id AS INTEGER)
                    WHERE demographic_profiles_fts MATCH ?
                    ORDER BY bm25(demographic_profiles_fts)
                    LIMIT ?
                    """,
                    (match_query, max(n * 10, 25)),
                ).fetchall()
            else:
                where_sql = " AND ".join(["name LIKE ?"] * len(tokens))
                params = [f"%{token}%" for token in tokens]
                rows = conn.execute(
                    f"""
                    SELECT name, payload
                    FROM demographic_profiles
                    WHERE {where_sql}
                    LIMIT 5000
                    """,
                    params,
                ).fetchall()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while searching profiles: {e!r}")
        finally:
            conn.close()

        if not rows:
            return []

        best = heapq.nlargest(n, rows, key=lambda row: fuzz.token_set_ratio(raw_query, row[0]))
        return [load_payload(row[1]) for row in best]

    def get_coordinates(self, display_label):
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT latitude, longitude
                FROM demographic_profiles
                WHERE name = ?
                """,
                (display_label,),
            ).fetchone()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while loading coordinates: {e!r}")
        finally:
            conn.close()

        if row is None or row[0] is None or row[1] is None:
            return None
        return (row[0], row[1])

    def query_extreme_profile_names(
        self,
        comp_column,
        universe_sl=None,
        universe_sls=None,
        group_sl=None,
        group=None,
        county_geoid=None,
        geofilter_conditions=None,
        n=10,
        lowest=False,
        exclude_values=None,
    ):
        if n <= 0:
            return []

        conn = self._connect()
        try:
            self._ensure_order_index(conn, comp_column)
            where_sql, params = self._build_profile_where_sql(
                conn,
                universe_sl=universe_sl,
                universe_sls=universe_sls,
                group_sl=group_sl,
                group=group,
                county_geoid=county_geoid,
                geofilter_conditions=geofilter_conditions,
                exclude_null_column=comp_column,
                exclude_values=exclude_values,
            )

            order = "ASC" if lowest else "DESC"
            query = f"""
                SELECT DISTINCT name
                FROM demographic_profiles
                WHERE {where_sql}
                ORDER BY {comp_column} {order}
                LIMIT ?
                """
            params.append(n)

            rows = conn.execute(query, params).fetchall()
            return [row[0] for row in rows]
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while querying extremes: {e!r}")
        finally:
            conn.close()

    def query_profile_names(
        self,
        universe_sl=None,
        universe_sls=None,
        group_sl=None,
        group=None,
        county_geoid=None,
        geofilter_conditions=None,
        n=0,
    ):
        conn = self._connect()
        try:
            where_sql, params = self._build_profile_where_sql(
                conn,
                universe_sl=universe_sl,
                universe_sls=universe_sls,
                group_sl=group_sl,
                group=group,
                county_geoid=county_geoid,
                geofilter_conditions=geofilter_conditions,
            )

            query = f"""
                SELECT DISTINCT name
                FROM demographic_profiles
                WHERE {where_sql}
                ORDER BY name
                """
            if n and n > 0:
                query += " LIMIT ?"
                params.append(n)

            rows = conn.execute(query, params).fetchall()
            return [row[0] for row in rows]
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while querying names: {e!r}")
        finally:
            conn.close()

    def query_profile_coordinates(
        self,
        universe_sl=None,
        universe_sls=None,
        group_sl=None,
        group=None,
        county_geoid=None,
        geofilter_conditions=None,
        exclude_name=None,
        min_latitude=None,
        max_latitude=None,
        min_longitude=None,
        max_longitude=None,
        n=0,
    ):
        conn = self._connect()
        try:
            where_sql, params = self._build_profile_where_sql(
                conn,
                universe_sl=universe_sl,
                universe_sls=universe_sls,
                group_sl=group_sl,
                group=group,
                county_geoid=county_geoid,
                geofilter_conditions=geofilter_conditions,
            )

            where_sql += " AND latitude IS NOT NULL AND longitude IS NOT NULL"
            if exclude_name:
                where_sql += " AND name != ?"
                params.append(exclude_name)
            if min_latitude is not None:
                where_sql += " AND latitude >= ?"
                params.append(min_latitude)
            if max_latitude is not None:
                where_sql += " AND latitude <= ?"
                params.append(max_latitude)
            if min_longitude is not None:
                where_sql += " AND longitude >= ?"
                params.append(min_longitude)
            if max_longitude is not None:
                where_sql += " AND longitude <= ?"
                params.append(max_longitude)

            query = f"""
                SELECT name, latitude, longitude
                FROM demographic_profiles
                WHERE {where_sql}
                """
            if n and n > 0:
                query += " LIMIT ?"
                params.append(n)

            return conn.execute(query, params).fetchall()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while querying coordinates: {e!r}")
        finally:
            conn.close()

    def query_profile_metric_rows(
        self,
        comp_column,
        universe_sl=None,
        universe_sls=None,
        group_sl=None,
        group=None,
        county_geoid=None,
        geofilter_conditions=None,
        include_counties_geoids=False,
    ):
        conn = self._connect()
        try:
            self._ensure_column(conn, "demographic_profiles", comp_column)
            where_sql, params = self._build_profile_where_sql(
                conn,
                universe_sl=universe_sl,
                universe_sls=universe_sls,
                group_sl=group_sl,
                group=group,
                county_geoid=county_geoid,
                geofilter_conditions=geofilter_conditions,
                exclude_null_column=comp_column,
            )
            select_columns = ["name", "latitude", "longitude", "population", comp_column]
            if include_counties_geoids:
                select_columns.append("counties_geoids")
            query = f"""
                SELECT {", ".join(select_columns)}
                FROM demographic_profiles
                WHERE {where_sql}
                  AND latitude IS NOT NULL
                  AND longitude IS NOT NULL
            """
            return conn.execute(query, params).fetchall()
        except sqlite3.Error as e:
            raise RuntimeError(f"unexpected sqlite error while querying metric rows: {e!r}")
        finally:
            conn.close()
