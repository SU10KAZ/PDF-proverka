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
data = "".join(p.read_text() for p in sorted(Path.cwd().glob("data_*.txt")))
Path(os.environ["FAKE_AGY_LOG"]).write_text(json.dumps({{"args": args, "message": message, "data": data}}))
mode = os.environ.get("FAKE_AGY_MODE", "ok")
print(json.dumps({{"event": "init", "init": {{"model": model, "json_schema": schema}}}}))
files = sorted(p.name for p in Path.cwd().glob("data_*.txt")) + sorted(p.name for p in Path.cwd().glob("img_*.png"))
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
    assert log["message"]["event"] == "user" and "ИЗОБРАЖЕНИЯ ЗАПРОСА: 2 файлов" in text
    assert "ПРОМПТ" not in text and log["data"].startswith("ПРОМПТ") and "--sandbox" in log["args"]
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
    for key, model in (("agy_neon", "gemini-4-neon-xhigh"), ("agy_neon_h", "gemini-4-neon-high"),
                       ("agy_neon_m", "gemini-4-neon-medium"), ("agy_neon_l", "gemini-4-neon-low"),
                       ("agy_carbon", "gemini-4-carbon-high"), ("agy_carbon_m", "gemini-4-carbon-medium"),
                       ("agy_hydrogen", "gemini-4-hydrogen-xhigh"),
                       ("agy_helium", "gemini-helium-xhigh"), ("agy_helium_h", "gemini-helium-high"),
                       ("agy_helium_m", "gemini-helium-medium"), ("agy_helium_l", "gemini-helium-low")):
        with contracts.use_profile(contracts.MODEL_PROFILES[key]):
            chosen = provider_mod.get_provider()
        assert isinstance(chosen, ap.AntigravityProvider) and chosen.model == model


def test_long_request_text_travels_as_files_and_must_be_read_completely(agy, monkeypatch):
    # agy режет сообщение длиннее ~190 КБ: текст идёт файлами, каждый файл обязан быть прочитан целиком.
    text = "\n".join(f"строка {i} " + "я" * (i % 900) for i in range(3000))
    parts = ap.split_text(text)
    assert len(parts) > 1 and all(p.count("\n") <= ap.DATA_LINES for p in parts)
    rebuilt = "".join(c + ("\n" if end else "") for c, end in ap.wrap(text))[:-1]
    assert rebuilt == text
    provider = ap.AntigravityProvider()
    assert call(provider, []) == {"value": "ok"}
    assert provider.last_transport["data_files"] == 1
    folder = agy / "probe"
    folder.mkdir()
    events = [{"step_update": {"step_type": "tool", "state": "DONE", "tool_name": "read_file",
                               "tool_info": {"parameters": {"Path": str(folder / "data_001.txt"), "StartLine": 1,
                                                            "EndLine": 300}}}}]
    audit = ap.audit_steps(events, folder, [], {"data_001.txt": 600})
    assert audit["missing"] == ["data_001.txt"]  # прочитана половина файла
    events.append({"step_update": {"step_type": "tool", "state": "DONE", "tool_name": "read_file",
                                   "tool_info": {"parameters": {"Path": str(folder / "data_001.txt"),
                                                                "StartLine": 301}}}})
    assert ap.audit_steps(events, folder, [], {"data_001.txt": 600})["missing"] == []


def test_antigravity_plan_allows_over_24_mib_and_2000px_while_claude_refuses(agy, monkeypatch):
    from backend.app.services.project_change_v3 import contracts, transport
    from backend.tests.project_change_v3.test_claude_opus_provider import png as raw_png

    # 2100 px and >24 MiB base64 (>32 MiB request): Antigravity stages files locally, Claude refuses.
    big = agy / "big_sheet.png"
    big.write_bytes(raw_png(2100, 1200, filler=os.urandom(26_000_000)))
    images = [{"path": str(big), "label": {"side": "NEW", "physical_page": 1}}]
    provider = ap.AntigravityProvider(model="gemini-4-neon-xhigh")
    assert call(provider, images) == {"value": "ok"}
    assert provider.last_transport["provider_transport_version"] == transport.ANTIGRAVITY_TRANSPORT_VERSION
    assert provider.last_transport["media_base64_bytes"] > transport.CLAUDE_MEDIA_BASE64_BYTES_MAX
    assert provider.last_transport["estimated_request_bytes"] > transport.CLAUDE_REQUEST_BYTES_MAX
    assert provider.last_transport["image_transport_lossy"] is False
    assert provider.last_transport["image_byte_identity_after_provider"] == "exact_local_file"

    with contracts.use_profile(contracts.MODEL_PROFILES["agy_neon"]):
        assert transport.provider_transport_version() == transport.ANTIGRAVITY_TRANSPORT_VERSION
    with pytest.raises(transport.TransportIntegrityError, match="base64 bytes"):
        transport.plan_claude("П" * 100, [str(big)])

    monkeypatch.setattr(transport, "ANTIGRAVITY_MEDIA_COUNT_MAX", 2)
    with pytest.raises(transport.TransportIntegrityError, match="above Antigravity limit 2"):
        transport.plan_antigravity("П" * 100, [str(big), str(big), str(big)])

    monkeypatch.setattr(transport, "ANTIGRAVITY_MEDIA_COUNT_MAX", 100)
    monkeypatch.setattr(transport, "ANTIGRAVITY_INPUT_BUDGET_TOKENS", 10)
    with pytest.raises(transport.TransportIntegrityError, match="Antigravity input budget"):
        transport.plan_antigravity("П" * 100, [str(big)])
