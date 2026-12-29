# Mixed reader checks

Record the checkout being tested.

~~~sh
git rev-parse HEAD
~~~

Run `mise run test`. The manifest declares an unsupported major and the
ledger has an older row, a current row and a future row. Neither file may
be rewritten and opening the manifest must not create an attempts directory.

The contract checks use the fields read at 38c1a0e for DAG, routing and
review. The result still uses impl_dag_single_task/v1. The SWE adapters
retain legacy keys and the decision adapter unwraps the old choice.
Keep the header flag off while a consumer binds the entire document hash.
Use the cross-checkout suite to verify the historical binaries separately.
