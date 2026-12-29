# File versions and the single-task result

Record the producer checkout when copying this corpus into Rhizome.

~~~sh
git rev-parse HEAD
~~~

The CLI emits v0 files by default. Set `IMPL_DAG_WRITE_V1=1` after
P1-10 passes for this edge. The writer adds an integer `version` of 1
to dag.json, routing.json and dag-review.json. Omission means v0.
The v1 field is transport metadata. Only that validated top-level
field is excluded from approval content. A change to any node,
routing choice or nested field still invalidates the whole review.

The single-task JSON field `schema_version` remains mandatory and
equal to `impl_dag_single_task/v1`. The fixture verdict concerns
schema identity. A failed execution can have a valid schema. Roll
back the new writer by unsetting the environment variable.
