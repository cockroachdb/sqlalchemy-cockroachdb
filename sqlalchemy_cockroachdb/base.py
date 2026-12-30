import collections
import threading
from sqlalchemy import text, Table, MetaData, Column, String, select, and_, tuple_
from sqlalchemy import ARRAY
from sqlalchemy import BIGINT
from sqlalchemy import BLOB
from sqlalchemy import DECIMAL
from sqlalchemy import DOUBLE_PRECISION
from sqlalchemy import FLOAT
from sqlalchemy import INTEGER
from sqlalchemy import NUMERIC
from sqlalchemy import REAL
from sqlalchemy import SMALLINT
from sqlalchemy import TEXT
from sqlalchemy import VARCHAR
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.dialects.postgresql import BYTEA, pg_catalog
from sqlalchemy.dialects.postgresql.pg_catalog import pg_namespace
from sqlalchemy.ext.compiler import compiles

from .stmt_compiler import CockroachCompiler, CockroachIdentifierPreparer
from .ddl_compiler import CockroachDDLCompiler


class _SavepointState(threading.local):
    """Hack to override names used in savepoint statements.

    To get the Session to do the right thing with transaction retries,
    we use the begin_nested() method, which executes a savepoint. We
    need to transform the savepoint statements that are a part of this
    retry loop, while leaving other savepoints alone. Unfortunately
    the interface leaves us with no way to pass this information along
    except via a thread-local variable.
    """

    def __init__(self):
        self.cockroach_restart = False


savepoint_state = _SavepointState()


class CockroachDBDialect(PGDialect):
    name = "cockroachdb"
    supports_empty_insert = True
    supports_multivalues_insert = True
    supports_sequences = False
    statement_compiler = CockroachCompiler
    preparer = CockroachIdentifierPreparer
    ddl_compiler = CockroachDDLCompiler

    multi_entries_to_ignore = frozenset(
        [
            (None, "geography_columns"),
            (None, "geometry_columns"),
            (None, "spatial_ref_sys"),
        ]
    )

    # Override connect so we can take disable_cockroachdb_telemetry as a connect_arg to sqlalchemy.
    # The option is not used any more, but removing it is a backwards-incompatible change.
    def connect(
        self,
        disable_cockroachdb_telemetry=False,
        **kwargs,
    ):
        return super().connect(**kwargs)

    def __init__(self, *args, **kwargs):
        if kwargs.get("use_native_hstore", False):
            raise NotImplementedError("use_native_hstore is not supported")
        if kwargs.get("server_side_cursors", False):
            raise NotImplementedError("server_side_cursors is not supported")
        kwargs["use_native_hstore"] = False
        kwargs["server_side_cursors"] = False
        super().__init__(*args, **kwargs)

    def initialize(self, connection):
        # Bypass PGDialect's initialize implementation, which looks at
        # server_version_info and performs postgres-specific queries
        # to detect certain features on the server. Set the attributes
        # by hand and hope things don't change out from under us too
        # often.
        super().initialize(connection)
        self.implicit_returning = True
        self.supports_smallserial = False
        self._backslash_escapes = False
        sversion = connection.scalar(text("select version()"))
        self._is_v2plus = " v1." not in sversion
        self._is_v21plus = self._is_v2plus and (" v2.0." not in sversion)
        self._is_v191plus = self._is_v21plus and (" v2.1." not in sversion)
        self._is_v192plus = self._is_v191plus and (" v19.1." not in sversion)
        self._is_v201plus = self._is_v192plus and (" v19.2." not in sversion)
        self._is_v202plus = self._is_v201plus and (" v20.1." not in sversion)
        self._is_v211plus = self._is_v202plus and (" v20.2." not in sversion)
        self._is_v212plus = self._is_v211plus and (" v21.1." not in sversion)
        self._is_v221plus = self._is_v212plus and (" v21.2." not in sversion)
        self._is_v222plus = self._is_v221plus and (" v22.1." not in sversion)
        self._is_v231plus = self._is_v222plus and (" v22.2." not in sversion)
        self._is_v232plus = self._is_v231plus and (" v23.1." not in sversion)
        self._is_v241plus = self._is_v232plus and (" v23.2." not in sversion)
        self._is_v242plus = self._is_v241plus and (" v24.1." not in sversion)
        self._is_v243plus = self._is_v242plus and (" v24.2." not in sversion)
        self._is_v251plus = self._is_v243plus and (" v24.3." not in sversion)
        self._is_v252plus = self._is_v251plus and (" v25.1." not in sversion)
        self._is_v253plus = self._is_v252plus and (" v25.2." not in sversion)
        self._is_v254plus = self._is_v253plus and (" v25.3." not in sversion)
        self._is_v261plus = self._is_v254plus and (" v25.4." not in sversion)
        self._is_v262plus = self._is_v261plus and (" v26.1." not in sversion)
        self._is_v263plus = self._is_v262plus and (" v26.2." not in sversion)
        self._has_native_json = self._is_v2plus
        self._has_native_jsonb = self._is_v2plus
        self._supports_savepoints = self._is_v201plus
        self.supports_native_enum = self._is_v202plus
        self.supports_identity_columns = True

    def _get_server_version_info(self, conn):
        # PGDialect expects a postgres server version number here,
        # although we've overridden most of the places where it's
        # used.
        return (12, 0, 0)

    def get_table_names(self, connection, schema=None, **kw):
        table_names = super().get_table_names(connection, schema=schema, **kw)
        if schema is None:
            for k in self.multi_entries_to_ignore:
                try:
                    table_names.remove(k[1])
                except ValueError:
                    pass
        return table_names

    def get_multi_columns(self, connection, schema, filter_names, scope, kind, **kw):
        _include_hidden = kw.get("include_hidden", False)
        multi_columns = super().get_multi_columns(
            connection, schema, filter_names, scope, kind, **kw
        )
        info_schema_columns = Table(
            "columns",
            MetaData(),
            Column("table_schema", String),
            Column("table_name", String),
            Column("column_name", String),
            Column("is_hidden", String),
            schema="information_schema",
        )
        pg_class = pg_catalog.pg_class

        # explicit schema: ("schema_name", "table_name")
        to_get = [(item[0][0], item[0][1]) for item in multi_columns if item[0][0] is not None]
        if to_get:
            qry = select(
                info_schema_columns.c.table_name,
                info_schema_columns.c.column_name,
                info_schema_columns.c.is_hidden,
            ).where(
                (
                    tuple_(
                        info_schema_columns.c.table_schema, info_schema_columns.c.table_name
                    ).in_(to_get)
                )
            )
            result = connection.execute(qry)
            is_hidden = {
                (row.table_name, row.column_name): (row.is_hidden == "YES") for row in result
            }
        else:
            is_hidden = dict()

        # no schema specified: (None, "table_name")
        visible_names = [
            t[1] for t, _ in multi_columns if t[0] is None and t not in self.multi_entries_to_ignore
        ]
        qry = (
            select(
                pg_class.c.relname.label("table_name"),
                info_schema_columns.c.column_name,
                info_schema_columns.c.is_hidden,
            )
            .select_from(
                pg_class.join(pg_namespace, pg_class.c.relnamespace == pg_namespace.c.oid).join(
                    info_schema_columns,
                    and_(
                        pg_namespace.c.nspname == info_schema_columns.c.table_schema,
                        pg_class.c.relname == info_schema_columns.c.table_name,
                    ),
                )
            )
            .where(pg_class.c.relname.in_(visible_names))
            .where(pg_catalog.pg_table_is_visible(pg_class.c.oid))
            .where(pg_namespace.c.nspname != "pg_catalog")
            .where(pg_namespace.c.nspname != "crdb_internal")
            .where(pg_namespace.c.nspname != "information_schema")
        )
        result = connection.execute(qry)
        is_hidden.update(
            {(row.table_name, row.column_name): (row.is_hidden == "YES") for row in result}
        )

        to_return = []
        for table, columns in multi_columns:
            if table not in self.multi_entries_to_ignore:
                for col in columns[:]:
                    key = (table[1], col["name"])
                    if is_hidden[key] and not _include_hidden:
                        columns.remove(col)
                    else:
                        col["is_hidden"] = is_hidden[key]
                        if col["default"] == "unique_rowid()":
                            col["autoincrement"] = True

                        # type mapping
                        if isinstance(col["type"], BYTEA):
                            col["type"] = BLOB()
                        elif isinstance(col["type"], ARRAY) and isinstance(
                            col["type"].item_type, BYTEA
                        ):
                            col["type"] = ARRAY(BLOB())
                        elif isinstance(col["type"], NUMERIC):
                            col["type"] = DECIMAL(col["type"].precision, col["type"].scale)
                        elif isinstance(col["type"], ARRAY) and isinstance(
                            col["type"].item_type, NUMERIC
                        ):
                            col["type"] = ARRAY(
                                (
                                    DECIMAL(
                                        col["type"].item_type.precision, col["type"].item_type.scale
                                    )
                                )
                            )
                        elif isinstance(col["type"], (DOUBLE_PRECISION, REAL)):
                            col["type"] = FLOAT()
                        elif isinstance(col["type"], ARRAY) and isinstance(
                            col["type"].item_type, (DOUBLE_PRECISION, REAL)
                        ):
                            col["type"] = ARRAY(FLOAT())
                        elif isinstance(col["type"], (BIGINT, SMALLINT)):
                            col["type"] = INTEGER()
                        elif isinstance(col["type"], ARRAY) and isinstance(
                            col["type"].item_type, (BIGINT, SMALLINT)
                        ):
                            col["type"] = ARRAY(INTEGER())
                        elif isinstance(col["type"], TEXT):
                            col["type"] = VARCHAR()
                        elif isinstance(col["type"], ARRAY) and isinstance(
                            col["type"].item_type, TEXT
                        ):
                            col["type"] = ARRAY(VARCHAR())
                to_return.append((table, columns))
        return to_return

    def get_multi_foreign_keys(
        self,
        connection,
        schema,
        filter_names,
        scope,
        kind,
        postgresql_ignore_search_path=False,
        **kw,
    ):
        result = super().get_multi_foreign_keys(
            connection,
            schema,
            filter_names,
            scope,
            kind,
            postgresql_ignore_search_path=postgresql_ignore_search_path,
            **kw,
        )
        if schema is None:
            result = dict(result)
            for k in self.multi_entries_to_ignore:
                result.pop(k, None)
        return result

    def get_indexes(self, conn, table_name, schema=None, **kw):
        if self._is_v192plus:
            indexes = super().get_indexes(conn, table_name, schema, **kw)
            # CockroachDB creates a UNIQUE INDEX automatically for each UNIQUE CONSTRAINT, and
            # there is no difference between unique indexes and unique constraints.  We need
            # to remove the `duplicates_constraints` value from unique indexes, otherwise
            # alembic tries to delete and recreate unique indexes.  This is consistent with
            # postgresql which doesn't set the duplicates_constraint flag on unique indexes
            for index in indexes:
                if index["unique"] and "duplicates_constraint" in index:
                    del index["duplicates_constraint"]
            return indexes

        # The Cockroach database creates a UNIQUE INDEX implicitly whenever the
        # UNIQUE CONSTRAINT construct is used. Currently we are just ignoring all unique indexes,
        # but we might need to return them and add an additional key `duplicates_constraint` if
        # it is detected as mirroring a constraint.
        # https://www.cockroachlabs.com/docs/stable/unique.html
        # https://github.com/sqlalchemy/sqlalchemy/blob/55f930ef3d4e60bed02a2dad16e331fe42cfd12b/lib/sqlalchemy/dialects/postgresql/base.py#L723
        q = """
            SELECT
                index_name,
                column_name,
                (not non_unique::bool) as unique,
                implicit::bool as implicit
            FROM
                information_schema.statistics
            WHERE
                table_schema = :table_schema
                AND table_name = :table_name
        """
        rows = conn.execute(
            text(q),
            {"table_schema": (schema or self.default_schema_name), "table_name": table_name},
        )
        indexes = collections.defaultdict(list)
        for row in rows:
            if row.implicit or row.unique:
                continue
            indexes[row.index_name].append(row)

        result = []
        for name, rows in indexes.items():
            result.append(
                {
                    "name": name,
                    "column_names": [r.column_name for r in rows],
                    "unique": False,
                }
            )
        return result

    def get_multi_indexes(self, connection, schema, filter_names, scope, kind, **kw):
        result = dict(
            super().get_multi_indexes(connection, schema, filter_names, scope, kind, **kw)
        )
        if schema is None:
            for k in self.multi_entries_to_ignore:
                result.pop(k, None)
        for indexes in result.values():
            for index in indexes:
                options = index.get("dialect_options", {})
                if options.get("postgresql_using") == "prefix":
                    # Reflect the SQL access method instead of the catalog name.
                    options["postgresql_using"] = "btree"
        return result

    def get_pk_constraint(self, conn, table_name, schema=None, **kw):
        if self._is_v21plus:
            return super().get_pk_constraint(conn, table_name, schema, **kw)

        # v2.0 does not know about enough SQL to understand the query done by
        # the upstream dialect. So run a dumbed down version instead.
        idxs = self.get_indexes(conn, table_name, schema=schema, **kw)
        if len(idxs) == 0:
            # virtual table. No constraints.
            return {}
        # The PK is always first in the index list; it may not always
        # be named "primary".
        pk = idxs[0]
        res = dict(constrained_columns=pk["column_names"])
        # The SQLAlchemy tests expect that the name field is only
        # present if the PK was explicitly renamed by the user.
        # Checking for a name of "primary" is an imperfect proxy for
        # this but is good enough to pass the tests.
        if pk["name"] != "primary":
            res["name"] = pk["name"]
        return res

    def get_multi_pk_constraint(self, connection, schema, filter_names, scope, kind, **kw):
        result = super().get_multi_pk_constraint(
            connection, schema, filter_names, scope, kind, **kw
        )
        if schema is None:
            result = dict(result)
            for k in self.multi_entries_to_ignore:
                result.pop(k, None)
        return result

    def get_unique_constraints(self, conn, table_name, schema=None, **kw):
        if self._is_v21plus:
            return super().get_unique_constraints(conn, table_name, schema, **kw)

        # v2.0 does not know about enough SQL to understand the query done by
        # the upstream dialect. So run a dumbed down version instead.
        res = []
        # Skip the primary key which is always first in the list.
        idxs = self.get_indexes(conn, table_name, schema=schema, **kw)
        if len(idxs) == 0:
            # virtual table. No constraints.
            return res
        for index in idxs[1:]:
            if index["unique"]:
                del index["unique"]
                res.append(index)
        return res

    def get_multi_check_constraints(self, connection, schema, filter_names, scope, kind, **kw):
        result = super().get_multi_check_constraints(
            connection, schema, filter_names, scope, kind, **kw
        )
        if schema is None:
            result = dict(result)
            for k in self.multi_entries_to_ignore:
                result.pop(k, None)
        return result

    def do_savepoint(self, connection, name):
        # Savepoint logic customized to work with run_transaction().
        if savepoint_state.cockroach_restart:
            connection.execute(text("SAVEPOINT cockroach_restart"))
        else:
            super().do_savepoint(connection, name)

    def do_rollback_to_savepoint(self, connection, name):
        # Savepoint logic customized to work with run_transaction().
        if savepoint_state.cockroach_restart:
            connection.execute(text("ROLLBACK TO SAVEPOINT cockroach_restart"))
        else:
            super().do_rollback_to_savepoint(connection, name)

    def do_release_savepoint(self, connection, name):
        # Savepoint logic customized to work with run_transaction().
        if savepoint_state.cockroach_restart:
            connection.execute(text("RELEASE SAVEPOINT cockroach_restart"))
        else:
            super().do_release_savepoint(connection, name)


# If alembic is installed, register an alias in its dialect mapping.
try:
    import alembic.ddl.postgresql
except ImportError:
    pass
else:

    class CockroachDBImpl(alembic.ddl.postgresql.PostgresqlImpl):
        __dialect__ = "cockroachdb"
        transactional_ddl = False

    @compiles(alembic.ddl.postgresql.PostgresqlColumnType, "cockroachdb")
    def visit_column_type(*args, **kwargs):
        return alembic.ddl.postgresql.visit_column_type(*args, **kwargs)

    @compiles(alembic.ddl.postgresql.ColumnComment, "cockroachdb")
    def visit_column_comment(*args, **kwargs):
        return alembic.ddl.postgresql.visit_column_comment(*args, **kwargs)


# If sqlalchemy-migrate is installed, register there too.
try:
    from migrate.changeset.databases.visitor import DIALECTS as migrate_dialects
except ImportError:
    pass
else:
    migrate_dialects["cockroachdb"] = migrate_dialects["postgresql"]
