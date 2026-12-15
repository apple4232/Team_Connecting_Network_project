"""Z.AI Chat Completions adapter for the shared recovery and diagnosis interface."""

import json
import math
import re
from urllib.error import HTTPError, URLError
from urllib.request import Request

from solar_provider import SolarError, _ERROR_CODE, _OPENER, _redact_sensitive, _redact_text


_ENDPOINT = "https://api.z.ai/api/paas/v4/chat/completions"
_JSON_MODE_MODELS = {"glm-5.3", "glm-5.3-flash", "glm-5.4"}
_JSON_FENCE = re.compile(r"```(?:json)?[ \t]*\r?\n(.*)\r?\n```", re.IGNORECASE | re.DOTALL)
_ZAI_SECRET_FIELDS = {"zaiapikey", "zaiaccesskey", "zaiaccesstoken"}
DEFAULT_MODEL = "glm-4.5-flash"


class ZaiError(SolarError):
    """Request failure compatible with callers' existing provider error handling."""


def _remove_key_fields(value):
    if isinstance(value, dict):
        return {key: _remove_key_fields(item) for key, item in value.items()
                if re.sub(r"[^a-z0-9]", "", key.lower()) not in _ZAI_SECRET_FIELDS}
    if isinstance(value, (list, tuple)):
        return [_remove_key_fields(item) for item in value]
    return value


def _error_code(exc, api_key):
    try:
        body = json.loads(exc.read(4096))
        candidate = body.get("code")
        if isinstance(body.get("error"), dict):
            candidate = body["error"].get("code", candidate)
        if type(candidate) is int:
            candidate = str(candidate)
        if (isinstance(candidate, str) and api_key not in candidate
                and (_ERROR_CODE.fullmatch(candidate) or re.fullmatch(r"[0-9]{1,8}", candidate))):
            return candidate
    except (AttributeError, OSError, ValueError):
        pass
    return "http_error"


def _parse_result(body):
    content = json.loads(body)["choices"][0]["message"]["content"]
    if not isinstance(content, str):
        raise ValueError("Missing message content")
    content = content.strip()
    fence = _JSON_FENCE.fullmatch(content)
    result = json.loads(fence.group(1) if fence else content)
    if not isinstance(result, dict):
        raise ValueError("Expected JSON object")
    return result


class ZaiProvider:
    """Make one Z.AI API request per completion using an in-memory key."""

    def __init__(self, api_key: str, timeout_s: float = 12, model: str = DEFAULT_MODEL):
        self._api_key = api_key.strip()
        if not self._api_key or not self._api_key.isascii() or any(
            ch.isspace() or not ch.isprintable() for ch in self._api_key
        ):
            raise ZaiError(None, "invalid_local_key", "Z.AI API 키 입력을 확인해 주세요.")
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("timeout_s must be finite and positive")
        self.model = model.strip()
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}", self.model):
            raise ZaiError(None, "invalid_local_model", "Z.AI 모델 이름을 확인해 주세요.")
        self.timeout_s = timeout_s
        self.calls = 0

    def complete(self, system: str, payload: dict, schema: dict) -> dict:
        """Decode a JSON object; callers also validate it against their own rules."""
        try:
            instruction = (system + "\n\nReturn only a JSON object matching this JSON Schema:\n"
                           + json.dumps(schema, ensure_ascii=False, allow_nan=False))
            safe_payload = _redact_sensitive(_remove_key_fields(payload), self._api_key)
            data = {
                "model": self.model,
                "do_sample": False,
                "max_tokens": 1600 if payload.get("phase") == "explanation" else 700,
                "messages": [
                    {"role": "system", "content": _redact_text(instruction, self._api_key)},
                    {"role": "user", "content": json.dumps(safe_payload, ensure_ascii=False, allow_nan=False)},
                ],
            }
            if self.model in _JSON_MODE_MODELS:
                data.update(response_format={"type": "json_object"}, reasoning_effort="low", max_tokens=2048)
            elif self.model.startswith(("glm-4.7", "glm-4.5")):
                data["thinking"] = {"type": "disabled"}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
        except (AttributeError, TypeError, ValueError, RecursionError):
            raise ZaiError(None, "invalid_local_request", "Z.AI 요청 데이터를 확인해 주세요.") from None

        request = Request(_ENDPOINT, data=body, method="POST", headers={
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        })
        self.calls += 1
        try:
            with _OPENER.open(request, timeout=self.timeout_s) as response:
                raw = response.read()
        except HTTPError as exc:
            with exc:
                code = _error_code(exc, self._api_key)
            detail = f"Z.AI HTTP {exc.code} ({code})"
            if (exc.code, code) == (429, "1305"):
                detail += " · 서버 일시 과부하"
            raise ZaiError(exc.code, code, detail) from None
        except (TimeoutError, URLError) as exc:
            if isinstance(exc, TimeoutError) or isinstance(exc.reason, TimeoutError):
                raise ZaiError(None, "timeout", "Z.AI API 응답 대기 시간이 초과됐습니다.") from None
            raise ZaiError(None, "connection_error", "Z.AI API에 연결할 수 없습니다.") from None
        except OSError:
            raise ZaiError(None, "connection_error", "Z.AI API 연결이 끊겼습니다.") from None

        try:
            result = _parse_result(raw)
        except (KeyError, IndexError, TypeError, ValueError, RecursionError):
            raise ZaiError(None, "invalid_response", "Z.AI 응답을 JSON 객체로 읽을 수 없습니다.") from None
        return _redact_sensitive(_remove_key_fields(result), self._api_key)
