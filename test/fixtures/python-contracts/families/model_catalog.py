"""Family: model_catalog / deepinfra-candidates.

Source of truth: the oracle modules ``model_catalog`` and ``impl_dag`` as
exercised by ``tests/test_model_catalog.py`` and
``tests/test_deepinfra_candidates.py``.

This family captures, with an INJECTED fetch (``impl_dag.MODEL_SOURCE`` patched
to a fixed list, exactly as the oracle tests do) and a temp pricing file:

1. ``model_score`` — the full profile/token scoring table (cost + fast).
2. ``shortlist`` — score-then-name ordering, the default size of 12 with
   appended fallbacks, the setting-driven size, and fallback de-duplication.
3. ``ModelCatalog`` — ``selectable`` (filter keeps allowed order, drops
   unknown), ``candidates`` (filtered sliced to shortlist size without
   fallbacks; unfiltered uses the profile shortlist), ``preferred`` (only set
   tiers, never trimmed), and ``require`` (sorted missing-model naming).
4. The ``impl_dag.py catalog`` CLI stdout bytes for the default ``cost`` profile
   and for a ``fast`` profile with a filter + preferred tiers set.
5. ``deepinfra-candidates`` — the live DeepInfra id list (pricing-marked or
   id-containing ``deepinfra``), the fewer-than-two-candidates error (exit 2),
   the ``deepinfra_models`` helper, and the repo-pricing helper result.
6. ``RouterFetch`` — the production fetch adapter with ``urllib.request.urlopen``
   faked in-process: sorted unique ids, the request the adapter builds (a plain
   URL string, NOT a ``urllib.request.Request``, so NO auth header is sent —
   the documented "RouterFetch does not authenticate on its own" behaviour), and
   the wrapped failure message.
7. The ``impl_dag.require_models`` seam (a ``DagError`` naming the missing ids).
8. Historical ``model_stats`` — the catalog's history surface, captured through
   the ``catalog`` CLI with a temp ledger holding one entry, so the
   ``ledger_summary`` rollup (``feature_count`` + per-model stats) is recorded.

HERMETICITY: sanitized env; ``urlopen`` is faked in-process (no socket); the
pricing file is a temp file; no paid calls and no live router.

NORMALIZATION: error text and id ordering are preserved byte-exact; only temp
paths are normalized to ``<TMP>`` per the shared policy. The repo-pricing helper
case reads the oracle's own ``pricing.json`` (``IMPL_DAG_PRICING`` is popped by
the oracle context), so it is a contract of that file's contents.
"""
import contextlib
import io
import json
import os
import sys
import urllib.request

# The fixed model list the oracle tests inject via MODEL_SOURCE.
MODELS = ["cheap", "code", "flash-x", "pro-big", "reasoning", "zeta"]

# The settings the oracle tests clear before each case.
_MODEL_SETTINGS = (
    "IMPL_DAG_MODELS", "IMPL_DAG_SHORTLIST_SIZE", "IMPL_DAG_PLAN_MODELS",
    "IMPL_DAG_EXEC_MODELS", "IMPL_DAG_VERIFY_MODELS",
)

# The (model_id, profile, expected_score) table from test_model_score_table.
_SCORE_TABLE = [
    ("cheap", "cost", -210),
    ("CHEAP-Flash", "cost", -145),
    ("flash-x", "cost", -55),
    ("mini-20b", "cost", -85),
    ("qwen-coder", "cost", -20),
    ("pro-big", "cost", 55),
    ("big-large", "cost", 80),
    ("max", "cost", 90),
    ("ultra", "cost", 100),
    ("code", "cost", -25),
    ("zeta", "cost", 0),
    ("fast", "fast", -215),
    ("flash-x", "fast", -65),
    ("lightning", "fast", -70),
    ("qwen-coder", "fast", -20),
    ("pro-big", "fast", 25),
    ("large", "fast", 70),
    ("max", "fast", 80),
    ("ultra", "fast", 90),
    ("code", "fast", -25),
    ("cheap", "fast", 0),
    ("mini-20b", "fast", 0),
]

# The pricing table from test_deepinfra_candidates.py.
_PRICING = {
    "glm-5-3": {"input_per_million": 0.9, "output_per_million": 3, "provider": "deepinfra"},
    "gemma-4-31b-it": {"input_per_million": 0.13, "output_per_million": 0.38, "provider": "deepinfra"},
    "offline-di": {"input_per_million": 1, "output_per_million": 1, "provider": "deepinfra"},
    "glm-5p3": {"input_per_million": 1.4, "output_per_million": 4.4, "provider": "fireworks"},
    "unlabelled": {"input_per_million": 1, "output_per_million": 1},
}
_LIVE = ["cheap", "gemma-4-31b-it", "glm-5-3", "glm-5p3", "kimi-k3-deepinfra", "unlabelled"]

# The ledger entry used to surface the historical model_stats rollup.
_LEDGER_ENTRY = {
    "schema_version": 1,
    "feature_id": "feat-20260101-demo-abc123",
    "profile": "cost",
    "model_bets": [
        {"node_id": "a", "stage": "exec", "model": "cheap", "outcome": "good", "weight": 2,
         "duration_seconds": 10.0, "cost_usd": 0.01},
        {"node_id": "b", "stage": "exec", "model": "cheap", "outcome": "wrong", "weight": 1,
         "duration_seconds": 30.0, "cost_usd": 0.03},
        {"node_id": "c", "stage": "verify", "model": "pro-big", "outcome": "good", "weight": 1,
         "duration_seconds": None, "cost_usd": None},
    ],
}


class _MonkeyPatcher:
    """Minimal monkey-patch helper (no pytest dependency)."""

    def __init__(self):
        self._patches = []

    def setattr(self, obj, name, value):
        old = getattr(obj, name, None)
        setattr(obj, name, value)
        self._patches.append((obj, name, old))

    def setenv(self, key, value):
        old = os.environ.get(key)
        os.environ[key] = value
        self._patches.append(("env", key, old))

    def delenv(self, key):
        old = os.environ.get(key)
        os.environ.pop(key, None)
        self._patches.append(("env", key, old))

    def restore(self):
        for obj, name, old in reversed(self._patches):
            if obj == "env":
                if old is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = old
            else:
                setattr(obj, name, old)


@contextlib.contextmanager
def _sanitized_env():
    """Clear the model settings for the duration of a case, then restore."""
    patcher = _MonkeyPatcher()
    for name in _MODEL_SETTINGS:
        patcher.delenv(name)
    try:
        yield patcher
    finally:
        patcher.restore()


class _FakeResponse:
    """A fake urlopen response whose context manager yields a text stream."""

    def __init__(self, text):
        self.text = text

    def __enter__(self):
        return io.StringIO(self.text)

    def __exit__(self, *exc):
        return False


class _FakeUrlopen:
    """Records the call the adapter makes and returns a fixed payload.

    This is installed before any RouterFetch call, so no real socket is opened.
    """

    def __init__(self, text='{"data": [{"id": "b"}, {"id": "a"}, {"id": "b"}, {"x": 1}, {"id": ""}]}'):
        self.text = text
        self.calls = []
        self.raise_oserror = None

    def __call__(self, url, timeout):
        self.calls.append({"url": url, "timeout": timeout,
                           "arg_type": type(url).__name__,
                           "is_request_object": isinstance(url, urllib.request.Request)})
        if self.raise_oserror is not None:
            raise OSError(self.raise_oserror)
        return _FakeResponse(self.text)


def _run_impl_dag(oracle, argv):
    """Run ``impl_dag.main()`` in-process and capture stdout/stderr/exit code."""
    impl_dag = oracle.load("impl_dag")
    out, err = io.StringIO(), io.StringIO()
    saved_argv = sys.argv
    sys.argv = ["impl_dag.py", *argv]
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = impl_dag.main()
    finally:
        sys.argv = saved_argv
    return {"exit_code": code, "stdout": out.getvalue(), "stderr": err.getvalue()}


def _derive_scoring(oracle, tmp):
    """model_score table + shortlist ordering/size/fallback cases."""
    model_catalog = oracle.load("model_catalog")
    cases = {}

    cases["model_score_table"] = [
        {"model_id": model_id, "profile": profile, "expected": expected,
         "actual": model_catalog.model_score(model_id, profile)}
        for model_id, profile, expected in _SCORE_TABLE
    ]

    with _sanitized_env():
        cases["shortlist_orders_by_score_then_name"] = {
            "cost": model_catalog.shortlist(MODELS, "cost"),
            "fast": model_catalog.shortlist(MODELS, "fast"),
        }

    with _sanitized_env():
        models14 = [f"m{i:02d}" for i in range(14)] + ["reasoning"]
        cases["shortlist_default_size_appends_fallbacks"] = model_catalog.shortlist(models14, "cost")

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_SHORTLIST_SIZE", "2")
        cases["shortlist_size_from_setting"] = model_catalog.shortlist(MODELS, "cost")

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_SHORTLIST_SIZE", "3")
        cases["shortlist_does_not_duplicate_fallbacks"] = model_catalog.shortlist(MODELS, "cost")

    return cases


def _derive_catalog(oracle, tmp):
    """ModelCatalog selectable/candidates/preferred/require cases."""
    model_catalog = oracle.load("model_catalog")
    cases = {}

    with _sanitized_env():
        cases["selectable_without_filter_is_everything_fetched"] = (
            model_catalog.ModelCatalog(lambda: list(MODELS)).selectable())

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_MODELS", "zeta,cheap,missing,flash-x")
        cases["selectable_filter_keeps_allowed_order_and_drops_unknown"] = (
            model_catalog.ModelCatalog(lambda: list(MODELS)).selectable())

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_MODELS", "zeta,cheap,flash-x,reasoning")
        patcher.setenv("IMPL_DAG_SHORTLIST_SIZE", "2")
        cases["candidates_filtered_sliced_to_shortlist_without_fallbacks"] = (
            model_catalog.ModelCatalog(lambda: list(MODELS)).candidates("cost"))

    with _sanitized_env():
        cases["candidates_unfiltered_use_shortlist"] = (
            model_catalog.ModelCatalog(lambda: list(MODELS)).candidates("cost"))

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_SHORTLIST_SIZE", "1")
        patcher.setenv("IMPL_DAG_EXEC_MODELS", "flash-x, cheap")
        patcher.setenv("IMPL_DAG_VERIFY_MODELS", "zeta")
        cases["preferred_only_lists_set_tiers_and_is_not_trimmed"] = (
            model_catalog.ModelCatalog(lambda: list(MODELS)).preferred())

    with _sanitized_env():
        cases["preferred_empty_when_nothing_set"] = (
            model_catalog.ModelCatalog(lambda: list(MODELS)).preferred())

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_MODELS", "zeta")
        catalog = model_catalog.ModelCatalog(lambda: list(MODELS))
        catalog.require(["cheap", "zeta"])
        cases["require_passes_for_available_and_ignores_models_filter"] = {"raised": None}

    with _sanitized_env():
        catalog = model_catalog.ModelCatalog(lambda: list(MODELS))
        try:
            catalog.require(["zz", "cheap", "aa"])
            message = None
        except model_catalog.ModelCatalogError as exc:
            message = str(exc)
        cases["require_names_sorted_missing_models"] = {"message": message}

    return cases


def _derive_router_fetch(oracle, tmp):
    """RouterFetch with urlopen faked in-process — no socket is opened."""
    model_catalog = oracle.load("model_catalog")
    cases = {}

    with _sanitized_env():
        fake = _FakeUrlopen()
        # Install the fake BEFORE any RouterFetch call, so no real network is used.
        patcher = _MonkeyPatcher()
        patcher.setattr(urllib.request, "urlopen", fake)
        try:
            ids = model_catalog.RouterFetch("http://router.test/")()
        finally:
            patcher.restore()
        cases["router_fetch_returns_sorted_unique_ids"] = {
            "ids": ids,
            "calls": fake.calls,
        }

    with _sanitized_env():
        fake = _FakeUrlopen()
        fake.raise_oserror = "down"
        patcher = _MonkeyPatcher()
        patcher.setattr(urllib.request, "urlopen", fake)
        try:
            try:
                model_catalog.RouterFetch("http://router.test")()
                message = None
            except model_catalog.ModelCatalogError as exc:
                message = str(exc)
        finally:
            patcher.restore()
        cases["router_fetch_wraps_failures"] = {"message": message}

    return cases


def _derive_impl_dag_seam(oracle, tmp):
    """The impl_dag.require_models seam raises DagError naming the missing ids."""
    impl_dag = oracle.load("impl_dag")
    cases = {}
    with _sanitized_env():
        patcher = _MonkeyPatcher()
        patcher.setattr(impl_dag, "MODEL_SOURCE", lambda: ["a"])
        try:
            impl_dag.require_models(["a"])
            ok_raised = None
            try:
                impl_dag.require_models(["a", "b"])
                error_message = None
            except impl_dag.DagError as exc:
                error_message = str(exc)
        finally:
            patcher.restore()
        cases["require_models_seam"] = {"available_raised": ok_raised, "missing_message": error_message}
    return cases


def _derive_catalog_cli(oracle, tmp):
    """The `catalog` CLI stdout bytes (default cost; fast with filter+preferred)."""
    impl_dag = oracle.load("impl_dag")
    cases = {}

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_LEDGER", str(tmp / "ledger.jsonl"))
        patcher.setenv("IMPL_DAG_ENV_FILE", str(tmp / "missing.env"))
        patcher.setattr(impl_dag, "MODEL_SOURCE", lambda: list(MODELS))
        cases["catalog_bytes_default_cost"] = _run_impl_dag(oracle, ["catalog", "--profile", "cost"])

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_LEDGER", str(tmp / "ledger.jsonl"))
        patcher.setenv("IMPL_DAG_ENV_FILE", str(tmp / "missing.env"))
        patcher.setenv("IMPL_DAG_MODELS", "zeta,cheap,missing,flash-x")
        patcher.setenv("IMPL_DAG_SHORTLIST_SIZE", "2")
        patcher.setenv("IMPL_DAG_PLAN_MODELS", "pro-big")
        patcher.setenv("IMPL_DAG_VERIFY_MODELS", "zeta, cheap")
        patcher.setattr(impl_dag, "MODEL_SOURCE", lambda: list(MODELS))
        cases["catalog_bytes_fast_with_filter_and_preferred"] = _run_impl_dag(
            oracle, ["catalog", "--profile", "fast"])

    return cases


def _derive_model_stats(oracle, tmp):
    """Historical model_stats: the catalog's history surface via a temp ledger.

    The oracle has no separate ``model_stats`` helper — the surface is
    ``bet_ledger.ledger_summary`` (``{"feature_count", "models"}``) surfaced by
    ``impl_dag.py catalog`` as ``history_size`` / ``model_stats``. We capture
    both the ledger rollup directly and the catalog CLI output that embeds it.
    """
    bet_ledger = oracle.load("bet_ledger")
    impl_dag = oracle.load("impl_dag")
    cases = {}

    ledger = tmp / "ledger.jsonl"
    ledger.write_text(json.dumps(_LEDGER_ENTRY) + "\n")

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_LEDGER", str(ledger))
        patcher.setenv("IMPL_DAG_ENV_FILE", str(tmp / "missing.env"))
        cases["ledger_summary_rollup"] = bet_ledger.ledger_summary()

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_LEDGER", str(ledger))
        patcher.setenv("IMPL_DAG_ENV_FILE", str(tmp / "missing.env"))
        patcher.setattr(impl_dag, "MODEL_SOURCE", lambda: list(MODELS))
        cases["catalog_cli_with_history"] = _run_impl_dag(oracle, ["catalog", "--profile", "cost"])

    return cases


def _derive_deepinfra(oracle, tmp):
    """deepinfra-candidates: live ids, the <2 error, the helper, repo pricing."""
    model_catalog = oracle.load("model_catalog")
    impl_dag = oracle.load("impl_dag")
    cost_accounting = oracle.load("cost_accounting")
    cases = {}

    pricing_path = tmp / "pricing.json"
    pricing_path.write_text(json.dumps(_PRICING))

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_PRICING", str(pricing_path))
        patcher.setenv("IMPL_DAG_LEDGER", str(tmp / "ledger.jsonl"))
        patcher.setenv("IMPL_DAG_ENV_FILE", str(tmp / "missing.env"))
        patcher.setattr(impl_dag, "MODEL_SOURCE", lambda: list(_LIVE))
        cases["candidates_are_live_deepinfra_ids_sorted"] = _run_impl_dag(
            oracle, ["deepinfra-candidates"])

    with _sanitized_env() as patcher:
        patcher.setenv("IMPL_DAG_PRICING", str(pricing_path))
        patcher.setenv("IMPL_DAG_LEDGER", str(tmp / "ledger.jsonl"))
        patcher.setenv("IMPL_DAG_ENV_FILE", str(tmp / "missing.env"))
        patcher.setattr(impl_dag, "MODEL_SOURCE", lambda: ["glm-5-3", "glm-5p3", "cheap"])
        cases["fewer_than_two_candidates_is_an_error"] = _run_impl_dag(
            oracle, ["deepinfra-candidates"])

    with _sanitized_env():
        cases["deepinfra_models_helper"] = model_catalog.deepinfra_models(_LIVE, _PRICING)

    # Repo pricing: IMPL_DAG_PRICING is popped by the oracle context, so this
    # reads the oracle's own pricing.json (a contract of that file's contents).
    with _sanitized_env():
        table = cost_accounting.pricing_table()
        repo_deepinfra = model_catalog.deepinfra_models(list(table), table)
        cases["repo_pricing_marks_router_deepinfra_models"] = {
            "table_size": len(table),
            "deepinfra_models": repo_deepinfra,
            "required_subset_present": {"glm-5-3", "deepseek-v4-1-flash", "kimi-k3-deepinfra"}
            <= set(repo_deepinfra),
        }

    return cases


def derive_model_catalog(oracle, tmp):
    cases = {}
    cases.update(_derive_scoring(oracle, tmp))
    cases.update(_derive_catalog(oracle, tmp))
    cases.update(_derive_router_fetch(oracle, tmp))
    cases.update(_derive_impl_dag_seam(oracle, tmp))
    cases.update(_derive_catalog_cli(oracle, tmp))
    cases.update(_derive_model_stats(oracle, tmp))
    cases.update(_derive_deepinfra(oracle, tmp))

    # Assert the captured values match the oracle's documented expectations, so
    # a broken oracle flow fails loudly here rather than capturing a wrong value.
    score_table = cases["model_score_table"]
    for entry in score_table:
        assert entry["actual"] == entry["expected"], (
            f"model_score({entry['model_id']!r}, {entry['profile']!r}): "
            f"got {entry['actual']!r}, expected {entry['expected']!r}")
    assert cases["candidates_unfiltered_use_shortlist"] == [
        "cheap", "flash-x", "code", "reasoning", "zeta", "pro-big"]
    assert cases["require_names_sorted_missing_models"]["message"] == (
        "model ids absent from small-router: aa, zz")
    assert cases["require_models_seam"]["missing_message"] == (
        "model ids absent from small-router: b")
    assert cases["router_fetch_returns_sorted_unique_ids"]["ids"] == ["a", "b"]
    assert cases["fewer_than_two_candidates_is_an_error"]["exit_code"] == 2
    assert "at least two distinct DeepInfra models" in (
        cases["fewer_than_two_candidates_is_an_error"]["stderr"])
    assert cases["repo_pricing_marks_router_deepinfra_models"]["required_subset_present"] is True
    assert cases["ledger_summary_rollup"]["feature_count"] == 1
    assert cases["catalog_cli_with_history"]["exit_code"] == 0
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "model_catalog.json",
    "derive": derive_model_catalog,
    "project": project,
}
