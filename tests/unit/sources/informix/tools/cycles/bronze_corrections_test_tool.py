# Dry run of the changes pipeline's corrections (informix_changes.py): for each bronze table
# silver reads, the corrections its latest full refresh needs, from the same SQL the
# pipeline runs (changes_sql.corrections_sql). It writes nothing. For each table it prints
# how many d rows the refresh would add, or why the pipeline would refuse it (an old log
# that doesn't fold, malformed LSNs, or a corrected log that doesn't fold to the new state).
#
# Run as a one-time serverless spark_python_task from the folder that holds changes_sql.py.
# Named *_test* so the connector's merge and wheel leave it out.
import argparse
import sys

import changes_sql


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="dry run of the changes pipeline's corrections")
    parser.add_argument("--bronze-schema", required=True, help="catalog.schema of bronze")
    parser.add_argument(
        "--silver-sql", required=True, help="the silver pipeline's SQL file(s), comma-separated"
    )
    parser.add_argument("--bronze-suffix", default="", help="what bronze table names end in")
    parser.add_argument("--tables", default="", help="comma-separated changes tables")
    args = parser.parse_args(argv)

    from pyspark.sql import SparkSession  # pylint: disable=import-outside-toplevel

    spark = SparkSession.builder.getOrCreate()
    sqls = []
    for path in (p.strip() for p in args.silver_sql.split(",") if p.strip()):
        with open(path, encoding="utf-8") as handle:
            sqls.append(handle.read())
    tables = changes_sql.silver_tables_of(sqls)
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

    failed = []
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
                refresh["micros"],
            )
            count = spark.sql(f"SELECT count(*) AS n FROM ({query}) AS c").first()["n"]
        except Exception as error:  # noqa: BLE001 - reported per table, the others go on
            print(f"{label}: REFUSED: {str(error).splitlines()[0][:400]}")
            failed.append(changes)
            continue
        print(f"{label}: {count} corrections")
    if failed:
        print(f"REFUSED: {', '.join(failed)}")
        return 1
    return 0


if __name__ == "__main__":
    # Exits only on a failure: a serverless spark_python_task fails on any SystemExit,
    # SystemExit(0) included.
    if main():
        sys.exit(1)
