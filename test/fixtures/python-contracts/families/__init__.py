"""Per-family modules for the Python-contract golden corpus.

Each module in this package owns exactly one fixture family: its derive
function, its comparison projection, and the private helpers/constants that
family needs. `capture.py` discovers these modules, sorts them by fixture name,
and drives capture/check over the resulting registry.

The shared machinery (normalization policy, oracle loader, fixture IO, case
runner, CLI runner) lives in `_shared.py` and is imported by every family
module.
"""
