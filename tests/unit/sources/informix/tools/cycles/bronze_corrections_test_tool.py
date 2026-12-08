# Dry run of the changes pipeline's corrections (informix_changes.py): for each bronze table
# silver reads, the corrections its latest full refresh needs, from the same SQL the
# pipeline runs (changes_sql.corrections_sql). It writes nothing. For each table it prints
# how many d rows the refresh would add, or why the pipeline would refuse it (the new log
# not sorting after the old one, an old log that doesn't fold, malformed LSNs, or a
# corrected log that doesn't fold to the new state).
#
# It ends by printing initial_snapshot_lsn_limit: the lowest LSN, but for deletes, of the
# rows the refreshes landed. A silver history that dates the initial snapshot's r rows from
# the beginning of time (the newhealth silver SQL) takes it, from the first refresh the
# changes pipeline carries on, as the pipeline parameter below which an r row is the
# initial snapshot's. LSNs are the server's, so one value serves every table.
#
# Run as a one-time serverless spark_python_task from the folder that holds changes_sql.py.
# Named *_test* so the connector's merge and wheel leave it out.
import argparse
import sys

import changes_sql


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="dry run of the changes pipeline's corrections")
    parser.add_argument("--bronze-schema", required=True, help="catalog.schema of bronze")
    parser.add_argument("--silver-sql", required=True, help="the silver pipeline's SQL file")
    parser.add_argument("--bronze-suffix", default="", help="what bronze table names end in")
    parser.add_argument("--tables", default="", help="comma-separated changes tables")
    args = parser.parse_args(argv)

    from pyspark.sql import SparkSession  # pylint: disable=import-outside-toplevel

    spark = SparkSession.builder.getOrCreate()
    with open(args.silver_sql, encoding="utf-8") as handle:
        tables = changes_sql.silver_tables(handle.read())
    only = {name.strip() for name in args.tables.split(",") if name.strip()}
    if only - set(tables):
        raise SystemExit(f"not in the silver SQL: {sorted(only - set(tables))}")
    catalog, schema = args.bronze_schema.split(".")
    types: dict[str, dict[str, str]] = {}
    for row in spark.sql(
        "SELECT table_name, column_name, full_data_type FROM "
        f"{catalog}.information_schema.columns WHERE table_schema = '{schema}'"
    ).collect():
        types.setdefault(row["table_name"], {})[row["column_name"]] = row["full_data_type"]

    def columns(source):
        fields = spark.sql(f"SELECT * FROM {source}").schema.fields
        return [(field.name, field.dataType.simpleString()) for field in fields]

    failed, limits = [], []
    for changes, keys in tables.items():
        if only and changes not in only:
            continue
        bronze = f"{args.bronze_schema}.{changes_sql.bronze_name(changes, args.bronze_suffix)}"
        history = spark.sql(
            "SELECT version, unix_micros(timestamp) AS micros, operationParameters "
            f"FROM (DESCRIBE HISTORY {bronze}) WHERE operation = 'DLT REFRESH' "
            "ORDER BY version DESC LIMIT 1"
        ).collect()
        if not history:
            print(f"{changes}: {bronze} was never fully refreshed")
            continue
        refresh = history[0]
        old_source = f"{bronze} VERSION AS OF {refresh['version'] - 1}"
        label = (
            f"{changes}: refresh {refresh['operationParameters']['updateId']} "
            f"(version {refresh['version']}), "
            + (f"keys ({', '.join(keys)})" if keys else "keyless")
        )
        try:
            query = changes_sql.corrections_sql(
                old_source,
                bronze,
                columns(old_source),
                columns(bronze),
                types.get(changes, {}),
                keys,
                f"timestamp_micros({refresh['micros']})",
                changes,
            )
            count = spark.sql(f"SELECT count(*) AS n FROM ({query}) AS c").first()["n"]
        except Exception as error:  # noqa: BLE001 - reported per table, the others go on
            print(f"{label}: REFUSED: {str(error).splitlines()[0][:400]}")
            failed.append(changes)
            continue
        floor = spark.sql(
            "SELECT min(least(_informix_commit_lsn, _informix_change_lsn)) AS lsn FROM "
            f"{bronze} WHERE _informix_op <> 'd' AND greatest(_informix_commit_lsn, "
            "_informix_change_lsn) > (SELECT max(greatest(_informix_commit_lsn, "
            f"_informix_change_lsn)) FROM {old_source})"
        ).first()["lsn"]
        if floor is not None:
            limits.append(floor)
        print(f"{label}: {count} corrections")
    if limits:
        print(
            f"initial_snapshot_lsn_limit: {min(limits)} (the refreshes' lowest LSN but for "
            "deletes: the silver pipeline parameter, from the first carried refresh on)"
        )
    if failed:
        print(f"REFUSED: {', '.join(failed)}")
        return 1
    return 0


if __name__ == "__main__":
    # Exits only on a failure: a serverless spark_python_task fails on any SystemExit,
    # SystemExit(0) included.
    if main():
        sys.exit(1)
