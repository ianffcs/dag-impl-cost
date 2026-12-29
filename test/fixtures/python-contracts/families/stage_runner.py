"""Family: stage_runner — subprocess JSON extraction from recorded transcripts."""
import json


def derive_stage_runner(oracle, tmp):
    stage_runner = oracle.load("stage_runner")
    cases = {}
    # token_usage walks nested usage objects; recorded transcripts exercise each shape.
    transcripts = {
        "flat": {"result": "R", "session_id": "S", "usage": {"input_tokens": 3, "output_tokens": 4}},
        "prompt_completion": {"result": "R", "usage": {"prompt_tokens": 7, "completion_tokens": 9}},
        "nested": [{"type": "x"}, {"result": "R2", "message": {"usage": {"input_tokens": 7, "output_tokens": 9}}}],
        "none": {"result": "R"},
    }
    for label, payload in transcripts.items():
        cases[f"token_usage_{label}"] = stage_runner.token_usage(payload)
    # last_json: a list payload yields its last element; an object is returned as-is.
    json_path = tmp / "exec.json"
    json_path.write_text(json.dumps([{"type": "system"}, {"result": "R", "session_id": "S1"}]))
    cases["last_json_list"] = stage_runner.last_json(json_path)
    json_path.write_text(json.dumps({"result": "R", "session_id": "S2"}))
    cases["last_json_object"] = stage_runner.last_json(json_path)
    # Invalid JSON is a StageError (exit-2 contract).
    json_path.write_text("{not json")
    try:
        stage_runner.last_json(json_path)
        cases["last_json_invalid"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["last_json_invalid"] = {"expected_error_type": type(exc).__name__,
                                      "message_prefix": str(exc).split(":")[0]}
    # QwenCli.command argv shape (no subprocess launched).
    cli = stage_runner.QwenCli()
    cases["qwen_command"] = cli.command("PROMPT", "m1", None)
    cases["qwen_command_resume"] = cli.command("PROMPT", "m1", "SESS")
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "stage_runner.json",
    "derive": derive_stage_runner,
    "project": project,
}
