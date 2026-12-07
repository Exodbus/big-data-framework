# Lab 10 – Star schema: answers

Trino 480, `fact_orders` built on top of the existing `silver.orders`/`silver.users` (2829 orders, 50 users, 6 products).
`dim_date` covers 118 days between the first and last order. `orders_by_state_month` has 51 rows after the `MERGE`
exercise added one order (`ex3-new-order-0001`).

## Are these checks sufficient to guarantee that every order is correctly represented in `fact_orders`? Give an example of a data defect that could go undetected, and identify additional checks needed.

No. The checks only verify that the transformation preserved what was already in `silver.orders` (same row count, same
total quantity, every row finds its three dimension keys) — they say nothing about whether the *source* values are
correct. Example: if a `quantity` value in `silver.orders` were wrong due to an upstream data-entry error, it would be
copied through unchanged into `fact_orders`, and all three assertions would still pass, because they compare the gold
layer against the silver layer, not against an independent source of truth. Additional checks: validate business rules
on the raw values (`quantity > 0`, no duplicate `order_id`), check that each dimension has no duplicate key
(`count(*) = count(DISTINCT user_key)` in `dim_user`, to catch a fan-out before it happens), and periodically reconcile
gold totals against the original raw extract rather than only against silver.

## What is the grain of `fact_orders`? Of `dim_date`?

`fact_orders`: one row per order, same grain as `silver.orders` (2829 rows either side). `dim_date`: one row per
calendar day (118 rows, one for every day between the first and the last order, including days with no order).

## Which assertion fails if `silver.users` contains the same `user_id` twice? Which one fails if an order has no product (`NULL`)?

A duplicate `user_id` in `silver.users` produces two rows in `dim_user` with the same `user_id` but two different
`user_key` values (`row_number()` numbers rows, not distinct users). The join `u.user_id = o.user_id` in `fact_orders`
then fans out: every order of that user is duplicated. This breaks `silver_orders == fact_orders` (and the units
assertion), because the fact table ends up with more rows than silver — not the "unmatched" assertion, since every row
still finds a match, just too many of them.

An order with a `NULL` product never matches any row in `dim_product` (`NULL = NULL` is not true in SQL), so
`product_key` stays `NULL` for that order. This is caught directly by the `unmatched` assertion
(`p.product_key IS NULL`), while the row-count and unit-count assertions still pass since the order itself is still
present in `fact_orders`, just with an unresolved dimension key.

## The surrogate keys are generated with `row_number()`. What happens to `user_key` if `dim_user` is rebuilt after a new user is added? What does it imply for `fact_orders`?

`row_number() OVER (ORDER BY user_id)` assigns keys from the current sort order of the whole table. Adding one user
shifts the `user_key` of every user whose `user_id` sorts after the new one — most keys change, not just a new one
appended at the end. Since `fact_orders` was built by looking up the *old* `user_key` values, it becomes stale as soon
as `dim_user` is rebuilt: its stored keys now point to different users than intended. `fact_orders` (and any other
table built on `dim_user`'s keys) must be rebuilt together with `dim_user`, or the key generation needs to be stable
across rebuilds (e.g. an actual surrogate key stored once, not recomputed from scratch every time).

## `dim_user` overwrites the attributes of a user. If a user moves to another state, which state do the past orders show? What would a dimension that keeps the history of the changes need?

Since `dim_user` is fully rebuilt (`CREATE TABLE AS`) from the current state of `silver.users`, it keeps no history: a
user who moves to another state gets a single row with their *current* state. Every order of that user in
`fact_orders` — past and future — ends up attributed to the new state once `dim_user` is refreshed, even orders placed
before the move. A dimension that keeps history (a Type 2 Slowly Changing Dimension) would need one row per version of
the user's attributes, each with a validity period (e.g. `valid_from`/`valid_to` or a `is_current` flag), and
`fact_orders` would need to look up the dimension row that was valid at the time of the order, not simply the latest
one.

## Compare `orders_by_state_month` and the star query which rebuilds it. Which questions does each one answer without a new table, and what does the star cost at query time?

`orders_by_state_month` answers exactly one question — orders/units/buyers by state and month — pre-computed and fast
to read (a direct `TableScan`, no joins), but any new question (by product, by year, by user cohort, by weekday…)
needs a brand new dedicated table and its own refresh logic. The star schema answers any question that can be
expressed as a join between `fact_orders` and the dimensions already built, including the exact same
`orders_by_state_month` breakdown, without creating anything new. The cost is paid at query time instead of at build
time: the star query needs three joins (`dim_date`, `dim_user`, `dim_product`) executed on every run, versus a single
table read for the pre-aggregated table — more CPU/IO per query, though at this dataset's scale both stayed
well under a second.
