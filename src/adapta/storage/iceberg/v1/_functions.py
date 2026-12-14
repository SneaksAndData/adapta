"""Iceberg reader (via REST Catalog)"""

import os
import time
from typing import Literal

import pandas
import polars
import pyiceberg
from polars import Expr, LazyFrame
from pyarrow.lib import RecordBatchReader, Schema
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import BooleanExpression
from pyiceberg.schema import Schema as IcebergSchema
from pyiceberg.table import ALWAYS_TRUE, DataScan
from pyiceberg.table import Table as IcebergTable

from adapta.storage.iceberg.v1._models import IcebergRestCatalogConfig
from adapta.storage.iceberg.v1._retries import (
    CATALOG_COMMIT_RETRY_BEHAVIOR,
    RetryBehavior,
)
from adapta.storage.models.expression_dsl.filter_expression import (
    Expression,
    compile_expression,
)
from adapta.storage.models.expression_dsl.iceberg_filter_expression import (
    IcebergFilterExpression,
)
from adapta.utils.metaframe import MetaFrame


def get_default_catalog(catalog_config: IcebergRestCatalogConfig) -> Catalog:
    """
    Loads a provided configuration as `default` Iceberg catalog
    """
    return load_catalog("default", **catalog_config.get_constructor_args)


def get_catalog(name: str, catalog_config: IcebergRestCatalogConfig) -> Catalog:
    """
    Loads a provided configuration as named catalog, using a provided name.
    """
    return load_catalog(name, **catalog_config.get_constructor_args)


def _apply_s3_endpoint_override(table: IcebergTable) -> IcebergTable:
    if "ADAPTA__ICEBERG_REST_CATALOG__S3_ENDPOINT_OVERRIDE" in os.environ:
        # FileIO's endpoint is taken directly from the catalog response
        # In case it differs from `s3.endpoint` set in catalog config, align them
        # Note that when vended credentials are used, table.config will take preference over client setting
        # thus endpoint is updated after catalog returns creds
        # this is necessary if your S3 service has multiple endpoints and client doesn't have access to the one used by catalog
        table.io.properties["s3.endpoint"] = os.environ["ADAPTA__ICEBERG_REST_CATALOG__S3_ENDPOINT_OVERRIDE"]
        table.config["s3.endpoint"] = os.environ["ADAPTA__ICEBERG_REST_CATALOG__S3_ENDPOINT_OVERRIDE"]

    return table


def _load_table(
    catalog: Catalog,
    schema: str,
    table_name: str,
    retry_behavior: RetryBehavior | None = None,
) -> IcebergTable:
    if retry_behavior:
        load_fn = retry_behavior(lambda: catalog.load_table(identifier=(schema, table_name)))
        return _apply_s3_endpoint_override(load_fn())

    return _apply_s3_endpoint_override(catalog.load_table(identifier=(schema, table_name)))


def load_using_catalog(
    schema: str,
    table_name: str,
    catalog: Catalog,
    row_filter: Expression | None = None,
    columns: tuple[str, ...] | None = None,
    limit: int | None = None,
    version_id: int | None = None,
    lazy_read: bool = False,
    retry_behavior: RetryBehavior | None = None,
) -> MetaFrame:
    """
    Loads an Iceberg table as a Metaframe, using provided catalog connection.

    Set PYICEBERG_MAX_WORKERS in your environment (defaults to CPU count).
    Increasing this (e.g., 16–32) speeds up concurrent Parquet downloads from cloud storage.

    :param schema: table schema name
    :param table_name: table name
    :param catalog: Iceberg catalog to use
    :param row_filter: Filter expression to be applied to a scan
    :param columns: Columns to return. If empty, all columns are returned.
    :param limit: Maximum number of rows to return. If empty, all rows are returned.
    :param version_id: Iceberg table version. If empty, reads the latest version,
    :param lazy_read: If true, returns Polars (LazyFrame) only convertable Metaframe
    :param retry_behavior: Optional backoff retry behavior for transient storage I/O operations
    """

    def _read_arrow_batch_reader(data_scan: DataScan) -> RecordBatchReader:
        if retry_behavior:
            return retry_behavior(data_scan.to_arrow_batch_reader)()
        return data_scan.to_arrow_batch_reader()

    def _read_polars(data_scan: DataScan) -> polars.DataFrame:
        if retry_behavior:
            return retry_behavior(data_scan.to_polars)()
        return data_scan.to_polars()

    def _read_pandas(data_scan: DataScan) -> pandas.DataFrame:
        if retry_behavior:
            return retry_behavior(data_scan.to_pandas)()
        return data_scan.to_pandas()

    row_filter_expression = None

    if row_filter:
        row_filter_expression = compile_expression(row_filter, IcebergFilterExpression)

    table = _load_table(catalog, schema, table_name, retry_behavior)

    scanner = table.scan(
        row_filter=row_filter_expression or ALWAYS_TRUE,
        selected_fields=columns or ("*",),
        limit=limit,
        snapshot_id=version_id,
    )

    if lazy_read:
        return MetaFrame(
            data=scanner,
            convert_to_polars=lambda s: polars.scan_arrow_c_stream(_read_arrow_batch_reader(s)),
            convert_to_pandas=None,
        )

    return MetaFrame(
        data=scanner,
        # use built-in DataScan converters
        convert_to_polars=_read_polars,
        convert_to_pandas=_read_pandas,
    )


def load_using_native_scan(
    schema: str,
    table_name: str,
    catalog: Catalog,
    version_id: int | None = None,
    reader_override: Literal["native", "pyiceberg"] = "pyiceberg",  # only use 'native' for AWS S3 backends
    retry_behavior: RetryBehavior | None = None,
) -> MetaFrame:
    """
    Loads an Iceberg table as a Metaframe, using native Polars Scanner. Field filtering and row expressions are not supported.
    This method relies on **UNSTABLE** API to ensure compatibility with S3 implementations outside AWS.
    Use of `load_using_catalog` is recommended for production applications.

    :param schema: table schema name
    :param table_name: table name
    :param catalog: Iceberg catalog to use
    :param version_id: Iceberg table version. If empty, reads the latest version
    :param reader_override: Native or pyiceberg reader
    :param retry_behavior: Optional backoff retry behavior for transient storage I/O operations
    """
    table = _load_table(catalog, schema, table_name, retry_behavior)

    return MetaFrame(
        table,
        # use built-in DataScan converters
        convert_to_polars=lambda table: polars.scan_iceberg(
            table,
            # Polars documentation considers this an unstable parameter.
            # In case lazyframe read fails, consider patching this to whatever will be supported
            reader_override=reader_override,
            snapshot_id=version_id,
            storage_options=table.config,
        ),
        convert_to_pandas=None,
    )


def collect_lazy_schema(data: polars.LazyFrame) -> Schema:
    """
    Read schema of a LazyFrame w/o materializing rows
    """
    polars_schema = data.collect_schema()
    return polars.DataFrame(schema=polars_schema).to_arrow().schema


def write_using_catalog(
    schema_name: str,
    table_name: str,
    catalog: Catalog,
    data: polars.DataFrame | polars.LazyFrame,
    write_chunk_size: int = 50_000,
    overwrite: bool = True,
    create_schema: bool = False,
    merge_columns: list[str] | None = None,
    delete_filter: Expression | None = None,
    retry_behavior: RetryBehavior | None = None,
) -> None:
    """
    Writes data to an Iceberg table from the provided Metaframe. Will create a table if it doesn't exist.
    Data is written in chunks to regulate memory usage.
    If `merge_columns` is provided an upsert will be performed
    If `delete_filter` is provided the data matching the filter will be deleted before performing the insert/update
    Note when using S3 compatible storage: if you are getting checksum validation errors, add these two env variables:
        os.environ["AWS_REQUEST_CHECKSUM_CALCULATION"] = "WHEN_REQUIRED"
        os.environ["AWS_RESPONSE_CHECKSUM_VALIDATION"] = "WHEN_REQUIRED"

    :param schema_name: name of the schema
    :param table_name: name of the table
    :param catalog: catalog to use for writing
    :param data: dataframe containing the data to write
    :param write_chunk_size: number of rows to write per chunk
    :param overwrite: flag to overwrite the existing data
    :param create_schema: flag to automatically create the schema if not exists
    :param merge_column: if provided an upsert will be performed using the list of columns for merging
    :param delete_filter: if provided all rows that match this expression will be deleted before writing data
    :param retry_behavior: Optional backoff retry behavior for transient storage I/O operations
    """

    def _get_table(table_schema: Schema) -> pyiceberg.table.Table:
        if create_schema:
            catalog.create_namespace_if_not_exists(namespace=schema_name)
        if catalog.table_exists(identifier=(schema_name, table_name)):
            return _load_table(catalog, schema_name, table_name)

        return catalog.create_table(
            identifier=(schema_name, table_name),
            schema=table_schema,
        )

    def _get_schema() -> Schema:
        if isinstance(data, polars.DataFrame):
            return data.to_arrow().schema

        return collect_lazy_schema(data)

    def _execute_transaction(
        table: IcebergTable,
        compiled_delete_filter: BooleanExpression | None,
    ) -> None:
        with table.transaction() as write_tx:
            if overwrite:
                write_tx.delete(delete_filter=ALWAYS_TRUE)
            if compiled_delete_filter:
                write_tx.delete(delete_filter=compiled_delete_filter)
            iterator = (
                data.iter_slices(n_rows=write_chunk_size)
                if isinstance(data, polars.DataFrame)
                else data.collect_batches(chunk_size=write_chunk_size)
            )
            for data_chunk in iterator:
                if merge_columns:
                    write_tx.upsert(data_chunk.to_arrow(), join_cols=merge_columns)
                else:
                    write_tx.append(data_chunk.to_arrow())

    delete_filter_expression = compile_expression(delete_filter, IcebergFilterExpression) if delete_filter else None

    if retry_behavior:
        target_table = _apply_s3_endpoint_override(retry_behavior(_get_table)(_get_schema()))
        retry_behavior(_execute_transaction)(target_table, delete_filter_expression)
        return

    target_table = _apply_s3_endpoint_override(_get_table(_get_schema()))
    _execute_transaction(target_table, delete_filter_expression)


def get_changes(
    schema_name: str,
    table_name: str,
    catalog: Catalog,
    from_snapshot_id: int,
    to_snapshot_id: int,
    tracking_column: str,
    primary_key_columns: tuple[str, ...],
    retry_behavior: RetryBehavior | None = None,
) -> tuple[
    LazyFrame,
    LazyFrame,
    LazyFrame,
]:
    """
    Retrieve changes between two snapshots as a MetaFrame
    """

    def _not_null_expr(suffix: str, fields: tuple[str, ...]) -> Expr:
        expr_base = polars.lit(1).eq(1)
        for field in fields:
            if suffix:
                expr_base = expr_base & polars.col(f"{field}_{suffix}").is_not_null()
            else:
                expr_base = expr_base & polars.col(field).is_not_null()

        return expr_base

    def _null_expr(suffix: str, fields: tuple[str, ...]) -> Expr:
        expr_base = polars.lit(1).eq(1)
        for field in fields:
            if suffix:
                expr_base = expr_base & polars.col(f"{field}_{suffix}").is_null()
            else:
                expr_base = expr_base & polars.col(field).is_null()

        return expr_base

    current_version: LazyFrame = load_using_catalog(
        schema_name,
        table_name,
        catalog,
        columns=(tracking_column, *primary_key_columns),
        version_id=to_snapshot_id,
        lazy_read=True,
        retry_behavior=retry_behavior,
    ).to_polars()
    previous_version: LazyFrame = load_using_catalog(
        schema_name,
        table_name,
        catalog,
        columns=(tracking_column, *primary_key_columns),
        version_id=from_snapshot_id,
        lazy_read=True,
        retry_behavior=retry_behavior,
    ).to_polars()

    def _current_version_full() -> LazyFrame:
        return load_using_catalog(
            schema_name,
            table_name,
            catalog,
            version_id=to_snapshot_id,
            lazy_read=True,
            retry_behavior=retry_behavior,
        ).to_polars()

    diff_table = (
        current_version.join(
            previous_version,
            on=primary_key_columns,
            how="full",
        )
        .collect()
        .lazy()
    )

    # Inserts: pk exists now, but didn't exist previously
    inserts = _current_version_full().join(
        diff_table.filter(_null_expr("right", primary_key_columns)), on=primary_key_columns, how="semi"
    )

    # Updates: pk exists in both, pick latest
    updates = _current_version_full().join(
        diff_table.filter(
            _not_null_expr("", primary_key_columns)
            & _not_null_expr("right", primary_key_columns)
            & (polars.col(tracking_column) != polars.col(f"{tracking_column}_right"))
        ).drop(polars.selectors.contains("_right")),
        on=primary_key_columns,
        how="semi",
    )

    # Deletes: pk existed previously, but doesn't exist now
    deletes = (
        diff_table.filter(_null_expr("", primary_key_columns))
        .drop(~polars.selectors.contains("_right"))
        .rename({f"{k}_right": k for k in primary_key_columns})
    )

    return inserts, updates, deletes


def set_property(
    schema_name: str,
    table_name: str,
    catalog: Catalog,
    property_name: str,
    property_value: str,
    retry_behavior: RetryBehavior | None = CATALOG_COMMIT_RETRY_BEHAVIOR,
) -> None:
    """
    Sets or updates a custom property on the specified Iceberg table.
    Retries with a freshly loaded table when the commit conflicts with a concurrent update.
    """

    def _do_set_property():
        table = _load_table(catalog, schema_name, table_name, retry_behavior)
        with table.transaction() as tx:
            tx.set_properties(
                {
                    property_name: property_value,
                }
            )

    if retry_behavior:
        retry_behavior(_do_set_property)()
        return

    _do_set_property()


def get_property(
    schema_name: str,
    table_name: str,
    catalog: Catalog,
    property_name: str,
    retry_behavior: RetryBehavior | None = None,
) -> str | None:
    """
    Retrieves a custom property from the specified Iceberg table
    """
    table = _load_table(catalog, schema_name, table_name, retry_behavior)
    return table.properties.get(property_name, None)


def get_schema(
    schema_name: str,
    table_name: str,
    catalog: Catalog,
    retry_behavior: RetryBehavior | None = None,
) -> IcebergSchema:
    """
    Retrieves a schema of the table
    """
    table = _load_table(catalog, schema_name, table_name, retry_behavior)
    return table.schema()


def get_current_snapshot(
    schema_name: str,
    table_name: str,
    catalog: Catalog,
    retry_behavior: RetryBehavior | None = None,
) -> int | None:
    """
    Retrieves a latest snapshot of the table
    """
    table = _load_table(catalog, schema_name, table_name, retry_behavior)
    current_snapshot = table.current_snapshot()
    if current_snapshot:
        return current_snapshot.snapshot_id

    return None


def wait_for_current_snapshot(
    schema_name: str,
    table_name: str,
    catalog: Catalog,
    timeout_seconds: int = 60,
    poll_interval_seconds: float = 0.2,
    retry_behavior: RetryBehavior | None = None,
) -> int | None:
    """
    Waits for a table snapshot commit to appear on the catalog.

    :param schema_name: Catalog schema/namespace name.
    :param table_name: Table name.
    :param catalog: Iceberg catalog.
    :param timeout_seconds: Maximum time to wait in seconds. Defaults to 60.
    :param poll_interval_seconds: Sleep interval between polls. Defaults to 0.2s (200ms).
    :param retry_behavior: Optional backoff retry behavior for transient storage I/O operations
    :return: Current snapshot ID or None if timed out / table has no snapshot.
    """
    start_time = time.monotonic()
    current_snapshot = get_current_snapshot(schema_name, table_name, catalog, retry_behavior=retry_behavior)
    while current_snapshot is None and (time.monotonic() - start_time) < timeout_seconds:
        time.sleep(poll_interval_seconds)
        current_snapshot = get_current_snapshot(schema_name, table_name, catalog, retry_behavior=retry_behavior)

    return current_snapshot
