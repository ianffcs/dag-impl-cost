# Offline recovery gate

Record the checked revision with both results.

~~~sh
git rev-parse HEAD
~~~

~~~sh
mise run test
bb -cp src:resources:test test/impl_dag/fixtures/failure_injection/serial.clj
~~~

The JVM suite exercises the lock and the real adaptive store in temporary
directories. Interrupting manifest replacement after writing temporary bytes
must preserve the running reservation across two reopens and reject a second
admission. A zero exit with surviving children must retain the
`uncertain-completion` error kind and leave the workspace unchanged.
A failed attempt records executor failure. It cannot certify that a surviving
process exited.

The offline Babashka command also exercises process outcomes and the evidence
files for timeout, truncated result, stale CGE and an unavailable router.
It substitutes a process-local lock in a private single-worker directory.
No test calls the real SWE dispatcher, model, router or CGE.
