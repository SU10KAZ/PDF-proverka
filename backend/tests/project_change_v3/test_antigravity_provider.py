"""Провайдер Antigravity (agy -p) без обращений к модели: поддельный CLI с тем же протоколом событий."""
import json
import os
from pathlib import Path
import stat
import sys

import pytest

from backend.app.services.project_change_v3 import antigravity_provider as ap
from backend.app.services.project_change_v3.provider import ProviderError

FAKE = r'''#!{python}
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
model = args[args.index("--model") + 1]
schema = json.loads(Path(args[args.index("--json-schema") + 1]).read_text())
message = json.loads(sys.stdin.readline())
Path(os.environ["FAKE_AGY_LOG"]).write_text(json.dumps({{"args": args, "message": message, "cwd": os.getcwd()}}))
mode = os.environ.get("FAKE_AGY_MODE", "ok")
print(json.dumps({{"event": "init", "init": {{"model": model, "json_schema": schema}}}}))
files = sorted(p.name for p in Path.cwd().glob("img_*.png"))
if mode == "skip":
    files = files[:1]
for name in files:
    print(json.dumps({{"event": "step_update", "step_update": {{"step_type": "tool", "state": "DONE",
        "tool_name": "read_file", "tool_info": {{"name": "read_file", "parameters": {{"Path": str(Path.cwd() / name)}}}}}}}}))
if mode == "escape":
    print(json.dumps({{"event": "step_update", "step_update": {{"step_type": "tool", "state": "DONE",
        "tool_name": "read_file", "tool_info": {{"parameters": {{"Path": "/etc/passwd"}}}}}}}}))
if mode == "shell":
    print(json.dumps({{"event": "step_update", "step_update": {{"step_type": "tool", "state": "DONE",
        "tool_name": "run_command", "tool_info": {{"parameters": {{}}}}}}}}))
print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "structured_output": {{"value": "ok"}},
    "num_turns": 1, "usage": {{"input_tokens": 100, "cache_read_tokens": 50, "output_tokens": 7, "thinking_tokens": 3}}}}}}))
'''

SCHEMA = {"type": "object", "additionalProperties": False, "required": ["value"],
          "properties": {"value": {"type": "string"}}}


@pytest.fixture
def agy(tmp_path, monkeypatch):
    script = tmp_path / "agy"
    script.write_text(FAKE.format(python=sys.executable))
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv(ap.BIN_ENV, str(script))
    monkeypatch.setenv(ap.WORK_ENV, str(tmp_path / "work"))
    monkeypatch.setenv("FAKE_AGY_LOG", str(tmp_path / "log.json"))
    return tmp_path


def png(path: Path, shade: int) -> dict:
    from PIL import Image
    Image.new("RGB", (40, 30), (shade, shade, shade)).save(path)
    return {"path": str(path), "label": {"side": "NEW", "physical_page": 1}}


def call(provider, images):
    return provider.complete(stage="MINING", call_id="c1", pair_id="p", prompt="ПРОМПТ", data={"x": 1},
                             schema=SCHEMA, images=images)


def test_images_travel_as_files_and_every_one_must_be_read(agy):
    images = [png(agy / "a.png", 10), png(agy / "b.png", 200)]
    provider = ap.AntigravityProvider(model="gemini-4-neon-xhigh")
    assert call(provider, images) == {"value": "ok"}
    log = json.loads((agy / "log.json").read_text())
    text = log["message"]["message"]["content"]
    assert log["message"]["event"] == "user" and text.startswith("ИЗОБРАЖЕНИЯ ЗАПРОСА: 2 файлов")
    assert "ПРОМПТ" in text and "--sandbox" in log["args"]
    receipt = provider.last_transport
    assert receipt["images_read"] == receipt["images_expected"] == 2
    assert receipt["usage"] == {"input_tokens": 150, "cached_input_tokens": 50, "output_tokens": 7,
                                "reasoning_output_tokens": 3}
    assert not any((agy / "work").iterdir())  # папка вызова удалена


@pytest.mark.parametrize("mode, code", [("skip", "provider_images_not_read"),
                                        ("escape", "provider_isolation_breach"),
                                        ("shell", "provider_isolation_breach")])
def test_unread_images_or_other_tools_reject_the_answer(agy, monkeypatch, mode, code):
    monkeypatch.setenv("FAKE_AGY_MODE", mode)
    provider = ap.AntigravityProvider()
    with pytest.raises(ProviderError) as exc:
        call(provider, [png(agy / "a.png", 10), png(agy / "b.png", 200)])
    assert exc.value.code == code
    assert provider.last_response == {"value": "ok"}  # ответ сохранён для журнала попыток


def test_model_mismatch_is_refused(agy, monkeypatch):
    provider = ap.AntigravityProvider(model="gemini-4-neon-xhigh")
    script = Path(os.environ[ap.BIN_ENV])
    script.write_text(script.read_text().replace('"model": model', '"model": "other"'))
    with pytest.raises(ProviderError) as exc:
        call(provider, [])
    assert exc.value.code == "provider_model_mismatch"


def test_profiles_pick_the_antigravity_transport(monkeypatch):
    from backend.app.services.project_change_v3 import contracts, provider as provider_mod
    for key, model in (("agy_neon", "gemini-4-neon-xhigh"), ("agy_carbon", "gemini-4-carbon-high"),
                       ("agy_hydrogen", "gemini-4-hydrogen-xhigh")):
        with contracts.use_profile(contracts.MODEL_PROFILES[key]):
            chosen = provider_mod.get_provider()
        assert isinstance(chosen, ap.AntigravityProvider) and chosen.model == model
