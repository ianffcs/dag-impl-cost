# CGE envelope cases

`envelope-cases.json` is a byte copy of context-graph-engine
`internal/envelope/testdata/envelope-cases.json`. cge owns the rule
(`envelope.Check`, `cge check-envelope`); this repository keeps its own
check at its trust seam and runs it against every case. Refresh the file
and the digest in the contract test together. Never edit it here.
