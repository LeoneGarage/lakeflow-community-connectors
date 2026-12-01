# Silver for the orders test, second example: order_items kept in a standard Delta table
# by a foreachBatch sink, beside the order_items materialized view of orders_silver.sql.
# Unlike the view, the table has history and time travel. Named *_test* so the
# connector's merge and wheel leave it out.
#
# Pipeline configuration: bronze_schema, as for orders_silver.sql, and
# order_items_delta_table, the table to write (<catalog>.<schema>.<table>).
#
# The pipeline does not manage a sink's table, so this file keeps it right itself:
# - Each micro-batch rebuilds the orders it touches from the whole bronze change log and
#   swaps their rows in with replaceWhere writes, ORDERS_PER_WRITE orders to a write. Delta
#   cannot delete one of several identical rows, so an order is always rewritten whole, in
#   one write; rebuilding from bronze rather than from the batch makes a retried batch
#   write the same rows.
# - batch_id 0 starts a stream: the first update, and every full refresh, which resets the
#   flow's checkpoint and replays bronze from its first row. That batch replaces the whole
#   table, clearing what the earlier stream wrote, and marks the table as this stream's
#   (table property MARKER). A later batch that finds a table without the mark, such as an
#   existing table the configuration was pointed at, replaces it whole as well: the rows
#   of orders no batch touches would otherwise stay in it.
# - A stream over an empty table runs no batch, so when bronze is empty as the pipeline
#   starts the table is emptied here, while the pipeline's graph is being defined, if it
#   is this stream's. That also happens on a run that only validates. It is safe on any
#   run: the table is then what bronze nets to, no rows, and every order bronze receives
#   later is rebuilt by the batch that brings it.
# The writes carry no txnAppId/txnVersion: batch ids start again at 0 after a full
# refresh, and Delta would skip those writes as already done.
from pyspark import pipelines as dp

BRONZE = f"{spark.conf.get('bronze_schema')}.order_items_log"
TARGET = spark.conf.get("order_items_delta_table")
# How many orders one replaceWhere write lists, and how many such writes a batch may take
# before it replaces the whole table instead. Each write reads the bronze change log once,
# so a batch reads it this many times at most.
ORDERS_PER_WRITE = 10000
WRITES_PER_BATCH = 5
# Marks the table as written by this pipeline's stream over this bronze table.
MARKER = "informix.orders_test.stream"
# The pipeline's id is in spark.pipelines.pipelineId; pipelines.id is an older name for it.
PIPELINE = spark.conf.get("spark.pipelines.pipelineId", None) or spark.conf.get("pipelines.id", "")
STREAM = f"{PIPELINE}:{BRONZE}"

# The counts per distinct row of orders_silver.sql's order_items_count_history as they are
# now, each row repeated once per copy: every source column, every column the connector
# adds left out (see the view). A count that fails one of the view's expectations fails
# the batch. Keep the two in step: an operation or a connector column added to one belongs
# in the other. orders_compare_test_tool.py compares both tables with the source, so a
# difference between them shows there.
REBUILD = """
SELECT inline(array_repeat(struct(* EXCEPT (__copies, __other_changes)), CAST(CASE
    WHEN __other_changes <> 0 THEN raise_error(concat(
      'order_items_delta: an operation other than r, c, u or d for order ',
      CAST(order_id AS STRING)))
    WHEN __copies < 0 THEN raise_error(concat(
      'order_items_delta: more deletes than inserts for a row of order ',
      CAST(order_id AS STRING)))
    ELSE __copies END AS INT)))
FROM (
  SELECT
    * EXCEPT (_informix_op, _informix_change_lsn, _informix_commit_lsn, _informix_tx_id,
              _informix_commit_time),
    sum(CASE WHEN _informix_op IN ('r', 'c', 'u') THEN 1
             WHEN _informix_op = 'd' THEN -1 ELSE 0 END) AS __copies,
    sum(CASE WHEN _informix_op IN ('r', 'c', 'u', 'd') THEN 0 ELSE 1 END) AS __other_changes
  FROM {bronze}
  WHERE {where}
  GROUP BY ALL)
"""


def write_orders(session, where=None):
    # The rows of the orders matching where (all orders when None) replace theirs.
    rows = session.sql(REBUILD.format(bronze=BRONZE, where=where or "true"))
    writer = rows.write.format("delta").mode("overwrite")
    if where is not None:
        writer = writer.option("replaceWhere", where)
    else:
        # A table taken over from something else may have other columns.
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(TARGET)


def marked(session):
    # Whether the table exists and is the one this stream wrote. Asked through SQL: a
    # serverless pipeline does not allow spark.catalog.tableExists.
    try:
        properties = session.sql(f"SHOW TBLPROPERTIES {TARGET}").collect()
    except Exception:  # no such table
        return False
    return any(row.key == MARKER and row.value == STREAM for row in properties)


def same_columns(session):
    # Whether the table has the columns a rebuild writes, by name and type. After a column
    # is added to the source, and so to bronze, it has not: rewriting a few orders can't
    # fill the column for the rest, so the table is written whole again, as the views are
    # computed again. A widened column (INT to BIGINT) is written whole too: a replaceWhere
    # write, which keeps the table's schema, failed to merge the two types.
    def columns(schema):
        return [(field.name, field.dataType) for field in schema]

    rebuilt = session.sql(REBUILD.format(bronze=BRONZE, where="false")).schema
    return columns(session.table(TARGET).schema) == columns(rebuilt)


def holds_rows(session, table):
    # Whether the table has a row; None when it cannot be read (it is not there yet).
    try:
        return bool(session.sql(f"SELECT 1 FROM {table} LIMIT 1").collect())
    except Exception:
        return None


def write_all(session):
    write_orders(session)
    if not marked(session):
        session.sql(f"ALTER TABLE {TARGET} SET TBLPROPERTIES ('{MARKER}' = '{STREAM}')")


@dp.foreach_batch_sink(name="order_items_delta_sink")
def order_items_delta_sink(df, batch_id):
    session = df.sparkSession
    if batch_id == 0 or not marked(session) or not same_columns(session):
        write_all(session)
        return
    limit = ORDERS_PER_WRITE * WRITES_PER_BATCH
    # order_id is an INT NOT NULL at the source.
    orders = sorted(
        int(row.order_id) for row in df.select("order_id").distinct().limit(limit + 1).collect()
    )
    if len(orders) > limit:
        write_all(session)
        return
    for at in range(0, len(orders), ORDERS_PER_WRITE):
        chunk = orders[at : at + ORDERS_PER_WRITE]
        write_orders(session, f"order_id IN ({', '.join(str(o) for o in chunk)})")


@dp.append_flow(target="order_items_delta_sink", name="order_items_delta_flow")
def order_items_delta_flow():
    return spark.readStream.table(BRONZE).select("order_id")


# A bronze table that is not there yet is left to the flow above to report, and a table
# this stream did not write is left alone: the first batch replaces it.
if marked(spark) and holds_rows(spark, BRONZE) is False and holds_rows(spark, TARGET):
    spark.sql(f"TRUNCATE TABLE {TARGET}")
