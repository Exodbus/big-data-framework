# Lab 9 – Silver to gold with Trino: answers

Trino 480 behind the Helm deployment of the previous lab. `silver.orders` has 2829 rows (rebuilt during the
Polaris lab), `silver.users` had to be re-registered in Polaris via `register_table` (the pointer had been lost
after a pod cleanup), snapshot `5945523599685035420`, 50 rows.

## What does the `catalog=` parameter of `connect()` change in the statements which follow?

It sets the default catalog: every `schema.table` reference (e.g. `silver.orders`) resolves inside that catalog,
no need to prefix `lakehouse.` on every statement.

## Trino types are not the Spark types. Which Trino type holds `ordered_at`? Does it keep a time zone?

`timestamp(6) with time zone`. Yes, the time zone is kept.

## The Spark lab declared `order_id` as a string because Spark has no `UUID` type. What does Trino report?

`varchar`, same as Spark. No dedicated `UUID` type is exposed here either.

## Explain the output of the queries just run.

`orphan_orders = 0`: every order's `user_id` exists in `users`, so the inner join doesn't drop any row. The
per-state breakdown matches the lab's sample output (AE, FM, TX...).

## Which test of the dbt lab does the orphan query replace? What would you write to run it on every refresh?

A dbt `relationships` test (foreign key) on `orders.user_id` → `users.user_id`. To automate it, add it as a dbt
test in `schema.yml`, or schedule the same check query after every gold refresh.

## Trino returned the results without a job to submit or a session to create. What does that tell about when to choose Trino instead of Spark?

Trino is an already-running service with no per-query session/JVM startup cost: a fit for interactive, frequent,
short queries. Spark has a session startup cost but is built for heavy batch work.

## How many snapshots does `silver.orders` have? Which engine wrote them?

1 snapshot (`7906241661102291133`, operation `overwrite`), written by Spark when the table was rebuilt. Trino only
reads it through the Polaris pointer (`register_table`).

## List the files of the table with `aws s3 ls`, and compare with the `$files` table. Which one does not need access to the bucket, and why?

`$files` reads the file list from the Iceberg manifests (already known from the metadata), so it only needs a
targeted read (`GetObject`) on those specific files, not a bucket listing (`ListBucket`) like `aws s3 ls` does.

## Why does `user_activity` use a `LEFT JOIN` while `orders_by_state_month` uses an inner join? Which one depends on the result of the orphan query?

`user_activity` wants to keep every user, even without an order (`LEFT JOIN` + `coalesce`). `orders_by_state_month`
only cares about actual orders, an inner join is enough. It's the one that depends on the orphan query result:
since `orphan_orders = 0`, both joins give the same total here, but an orphan order would have silently
disappeared with the inner join.

## `current_date` makes `age` change each day. What does it imply for the refresh of the table?

`age` is only accurate as of the moment it was computed; the table needs a regular refresh (e.g. a daily job) to
keep it current, unlike the order aggregates which are a fixed historical fact.

## Where do the data files of the gold tables live, and who decided their location?

`s3://user-c-affile-ece/warehouse/gold/<table>/...` (`s3://` scheme, not `s3a://` like the Spark tables): Polaris
chose the location, same as `silver.users` which was also created directly through Polaris rather than registered
from existing metadata.

## How many snapshots does the table have after the refresh, and what is the `operation` of each?

3 snapshots: `append` (initial creation), `delete` (the `DELETE FROM`), `append` (the replacement `INSERT`).

## Between the `DELETE` and the `INSERT`, a dashboard reads the table. What does it see? What would change with a `MERGE`?

It would see an empty table (0 rows), since `DELETE` and `INSERT` are two separate Iceberg commits and a
concurrent reader can land between the two. A `MERGE` would do both in a single transaction/snapshot, removing
that visible empty window.

## What does each engine need to run the `top_products` query, beyond the query itself: a session, a package, credentials, a job?

Spark needs a session (JVM, driver/executors) and an Iceberg package loaded for the interactive run. Trino just
needs a connection to an already-running cluster; no session or job to submit client-side.

## For each of these cases, would you choose Trino or Spark: a dashboard refreshed every minute on the gold layer, a nightly transformation of 10 TB of bronze files, a data scientist exploring the silver layer with a query.

Dashboard every minute → Trino (low latency, no startup cost). Nightly 10 TB transformation → Spark (built for
large-scale batch, scales out). Ad hoc exploration of the silver layer → Trino (fast interactive queries, no
dedicated cluster needed).

## Trino fails the whole query when a worker is lost, unless fault-tolerant execution is enabled. Why is it acceptable for the queries of this lab, and not for a transformation of 10 TB?

This lab's queries are short (a few seconds): losing a worker costs little, the whole query can just be retried.
A 10 TB transformation can run for hours, so retrying it all from scratch after losing a worker would be far too
costly: it needs stage-level resilience (like Spark provides).
