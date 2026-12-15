"""Solar Pro 4 structured Chat Completions client."""

import json
import math
import re
from typing import Any, Optional
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener


_ENDPOINT = "https://api.upstage.ai/v1/chat/completions"
_SENSITIVE_FIELDS = {
    "apikey", "upstageapikey", "authorization", "proxyauthorization", "password",
    "token", "accesstoken", "refreshtoken", "secret", "clientsecret", "credentials",
    "filepath", "localpath", "outputpath", "inputpath", "filename", "filecontent",
}
_BEARER_VALUE = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+")
_ERROR_CODE = re.compile(r"[a-zA-Z][a-zA-Z0-9_-]{0,63}")


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = build_opener(_NoRedirect())


class SolarError(Exception):
    """Request failure with diagnostics suitable for display or logging."""

    def __init__(self, status: Optional[int], code: str, safe_text: str):
        super().__init__(safe_text)
        self.status = status
        self.code = code
        self.safe_text = safe_text


def _redact_text(value: str, api_key: str) -> str:
    if api_key:
        value = value.replace(api_key, "[REDACTED]")
    return _BEARER_VALUE.sub("Bearer [REDACTED]", value)


def _redact_sensitive(value: Any, api_key: str) -> Any:
    if isinstance(value, dict):
        return {
            _redact_text(key, api_key): _redact_sensitive(item, api_key)
            for key, item in value.items()
            if re.sub(r"[^a-z0-9]", "", key.lower()) not in _SENSITIVE_FIELDS
        }
    if isinstance(value, (list, tuple)):
        return [_redact_sensitive(item, api_key) for item in value]
    if isinstance(value, str):
        return _redact_text(value, api_key)
    return value


class SolarProvider:
    """Calls Upstage once per completion using an in-memory API key."""

    def __init__(self, api_key: str, timeout_s: float = 12, model: str = "solar-pro-4"):
        self._api_key = api_key.strip()
        if not self._api_key or not self._api_key.isascii() or any(
            ch.isspace() or not ch.isprintable() for ch in self._api_key
        ):
            raise SolarError(None, "invalid_local_key", "Solar API 키 입력을 확인해 주세요.")
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("timeout_s must be finite and positive")
        self.timeout_s = timeout_s
        self.model = model
        self.calls = 0

    def complete(self, system: str, payload: dict, schema: dict) -> dict:
        """Return the JSON object generated for the supplied response schema."""
        try:
            body = json.dumps({
                "model": self.model,
                "temperature": 0,
                "max_tokens": 700,
                "messages": [
                    {"role": "system", "content": _redact_text(system, self._api_key)},
                    {"role": "user", "content": json.dumps(
                        _redact_sensitive(payload, self._api_key), ensure_ascii=False,
                        allow_nan=False,
                    )},
                ],
                "response_format": {"type": "json_schema", "json_schema": {
                    "name": "network_project_response", "strict": True, "schema": schema,
                }},
            }, ensure_ascii=False, allow_nan=False).encode("utf-8")
        except (AttributeError, TypeError, ValueError, RecursionError):
            raise SolarError(None, "invalid_local_request", "Solar 요청 데이터를 확인해 주세요.") from None

        request = Request(_ENDPOINT, data=body, method="POST", headers={
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        })
        self.calls += 1

        try:
            with _OPENER.open(request, timeout=self.timeout_s) as response:
                response_body = response.read()
        except HTTPError as exc:
            code = "http_error"
            with exc:
                try:
                    candidate = json.loads(exc.read(4096))["error"]["code"]
                    if (isinstance(candidate, str) and _ERROR_CODE.fullmatch(candidate)
                            and self._api_key not in candidate):
                        code = candidate
                except (KeyError, TypeError, ValueError, OSError):
                    pass
            raise SolarError(exc.code, code, f"Solar HTTP {exc.code} ({code})") from None
        except TimeoutError:
            raise SolarError(None, "timeout", "Solar API 응답 대기 시간이 초과됐습니다.") from None
        except URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                raise SolarError(None, "timeout", "Solar API 응답 대기 시간이 초과됐습니다.") from None
            raise SolarError(None, "connection_error", "Solar API에 연결할 수 없습니다.") from None
        except OSError:
            raise SolarError(None, "connection_error", "Solar API 연결이 끊겼습니다.") from None

        try:
            content = json.loads(response_body)["choices"][0]["message"]["content"]
            result = json.loads(content)
            if not isinstance(result, dict):
                raise ValueError
        except (KeyError, IndexError, TypeError, ValueError):
            raise SolarError(None, "invalid_response", "Solar 응답을 JSON 객체로 읽을 수 없습니다.") from None
        return _redact_sensitive(result, self._api_key)
