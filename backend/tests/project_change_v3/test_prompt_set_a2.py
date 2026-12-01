"""Набор промптов a2: a1 плюс правило проверки о распознанном тексте (испытано как «mdfix» 30.11.2026)."""
import hashlib
import subprocess
import sys

CODE = (
    "import hashlib, json\n"
    "from backend.app.services.project_change_v3 import contracts as c\n"
    "print(json.dumps({n: hashlib.sha256(getattr(c, n).encode('utf-8')).hexdigest() for n in "
    "('MAPPER_PROMPT', 'MINER_PROMPT', 'DEDUPE_PROMPT', 'UNMATCHED_PROMPT', 'VERIFY_PROMPT')}))\n")


def prompts(prompt_set: str) -> dict:
    import json, os
    env = {**os.environ, "PROJECT_COMPARISON_V3_PROMPT_SET": prompt_set, "PYTHONDONTWRITEBYTECODE": "1"}
    out = subprocess.run([sys.executable, "-c", CODE], env=env, capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def test_a2_changes_only_the_verification_prompt():
    a1, a2 = prompts("a1"), prompts("a2")
    assert {k for k in a1 if a1[k] != a2[k]} == {"VERIFY_PROMPT"}
    # the exact text tested in the verifier_mdfix series
    assert a2["VERIFY_PROMPT"] == "ace6a66d3b56925e58e1ebc5ac7516c0ce1ee11db5904924f3ad3dd66df77940"
    assert a1["VERIFY_PROMPT"] == "56cdbae09173d35727cb0dc2af87d4d12606c5db55ed00ebaedc3377b24287ae"


def test_unknown_prompt_set_is_refused():
    import os
    env = {**os.environ, "PROJECT_COMPARISON_V3_PROMPT_SET": "a3"}
    out = subprocess.run([sys.executable, "-c", CODE], env=env, capture_output=True, text=True)
    assert out.returncode != 0 and "a1 or a2" in out.stderr
