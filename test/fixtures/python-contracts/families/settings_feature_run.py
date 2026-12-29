"""Family: settings + feature_run — config rows, feature-id format, path builders."""
from ._shared import normalize_feature_id

# The feature-id slug under test and the descriptive policy text live here so
# the fixture regenerates from the oracle alone.
_FEATURE_ID_SLUG = "obs11 test"
_FEATURE_ID_FORMAT = "feat-YYYYMMDD-<slug-dashes>-<pid-hex>"
_FEATURE_ID_ALGORITHM = ("feat-YYYYMMDD-<slug>-<pid-hex>; slug = first 5 lowercase alnum tokens of "
                         "task joined by dashes; suffix is the process PID in hex")
_FEATURE_ID_NORMALIZATION = ("the pid-hex suffix is environment-dependent — fixtures pin the FORMAT "
                             "and the captured value with the date fixed; the suffix field is normalized "
                             "in comparisons")
_MASKING_POLICY = ("is_secret(name) rows are masked to '****' in config_rows output regardless of "
                   "actual value")


def derive_settings_feature_run(oracle):
    settings = oracle.load("settings")
    feature_run = oracle.load("feature_run")
    rows = settings.config_rows()
    secret_rows = [row for row in rows if row["name"] == "OBS_JDBC_PASSWORD"]
    # new_feature_id is date- and pid-dependent; derive the format and normalize.
    feature_id = feature_run.new_feature_id(_FEATURE_ID_SLUG)
    normalized_id = normalize_feature_id(feature_id)
    paths = {
        "feature_path": str(feature_run.feature_path(feature_id)),
        "status_path": str(feature_run.status_path(feature_id)),
        "node_dir": str(feature_run.node_dir(feature_id, "a")),
    }
    normalized_paths = {key: value.replace(feature_id, normalized_id) for key, value in paths.items()}
    return {
        "config_rows": {
            "row_count": len(rows),
            "row_keys": sorted(rows[0].keys()) if rows else [],
            "secret_rows_sample": secret_rows,
            "masking_policy": _MASKING_POLICY,
        },
        "feature_id": {
            "input_slug": _FEATURE_ID_SLUG,
            "expected_format": _FEATURE_ID_FORMAT,
            "captured_value": normalized_id,
            "algorithm": _FEATURE_ID_ALGORITHM,
            "normalization": _FEATURE_ID_NORMALIZATION,
        },
        "paths": normalized_paths,
    }


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "settings_feature_run.json",
    "derive": lambda oracle, tmp: derive_settings_feature_run(oracle),
    "project": project,
}
