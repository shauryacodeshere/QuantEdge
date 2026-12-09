"""FYERS API v3 individual-app authentication and secure local token storage.

Official documented flow (verified 2026-12-09):
1. Manual browser authorization via `GET https://api-t1.fyers.in/api/v3/generate-authcode`.
2. Authorization-code exchange via `POST https://api-t1.fyers.in/api/v3/validate-authcode`
   using `appIdHash = SHA256(f"{app_id}:{secret_key}")`.
3. Daily access tokens expire around 06:30 IST; individual apps require fresh daily 2FA login.
4. Deprecated refresh-token flows, account passwords, PINs, and TOTP seeds are NOT used/stored.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import stat
import tempfile
import urllib.parse
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, SecretStr, ValidationError

from quantedge.core.config import FyersPlan
from quantedge.ingestion.contracts import AuthenticationState, AuthStatus
from quantedge.ingestion.exceptions import (
    ProviderAuthenticationError,
    ProviderNetworkError,
    ProviderResponseError,
)
from quantedge.ingestion.http import HttpTransport

_IST = ZoneInfo("Asia/Kolkata")
_FYERS_DAILY_EXPIRY_IST = time(6, 30)


def compute_fyers_daily_expiry_utc(authenticated_at_utc: datetime) -> datetime:
    """Compute conservative daily token expiry at next 06:30 IST converted to UTC."""
    auth_ist = authenticated_at_utc.astimezone(_IST)
    expiry_date = auth_ist.date()
    if auth_ist.time() >= _FYERS_DAILY_EXPIRY_IST:
        expiry_date = expiry_date + timedelta(days=1)
    expiry_ist = datetime.combine(expiry_date, _FYERS_DAILY_EXPIRY_IST, tzinfo=_IST)
    return expiry_ist.astimezone(UTC)


def compute_app_id_hash(app_id: SecretStr, secret_key: SecretStr) -> str:
    """Compute FYERS v3 `appIdHash = sha256(f'{app_id}:{secret_key}')` hex digest."""
    raw = f"{app_id.get_secret_value()}:{secret_key.get_secret_value()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _fingerprint(value: SecretStr) -> str:
    return hashlib.sha256(value.get_secret_value().encode("utf-8")).hexdigest()[:12]


def _write_private_json(path: Path, payload: Mapping[str, Any], *, label: str) -> None:
    """Atomically write JSON to `path` with `0o700` parent dir and `0o600` file permissions."""
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)

    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
    except Exception as exc:
        if tmp_path.exists():
            tmp_path.unlink()
        raise ProviderAuthenticationError(
            f"Failed to persist FYERS {label} file ({type(exc).__name__})."
        ) from None


def _read_private_json(path: Path, *, label: str) -> Any | None:
    """Read JSON from `path` after verifying owner-only (`0o600`) file permissions."""
    if not path.is_file():
        return None
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise ProviderAuthenticationError(
            f"FYERS {label} file permissions are too permissive; expected owner-only (0600)."
        )
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ProviderAuthenticationError(
            f"Stored FYERS {label} file is unreadable or malformed ({type(exc).__name__})."
        ) from None


class FyersTokenRecord(BaseModel):
    """Persisted local token record (stored strictly outside Git with 0600 permissions)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    access_token: SecretStr
    created_at_utc: datetime
    expires_at_utc: datetime
    plan: FyersPlan
    app_id_fingerprint: str


class PendingAuthStateRecord(BaseModel):
    """Single-use, time-bounded OAuth CSRF state persisted with 0600 permissions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    state: SecretStr
    created_at_utc: datetime
    expires_at_utc: datetime


class FileTokenStore:
    """Secure file-backed token store enforcing 0700 parent dir and 0600 file permissions."""

    def __init__(self, path: Path) -> None:
        self._path = path

    @property
    def path(self) -> Path:
        """Return target token file path."""
        return self._path

    def save(self, record: FyersTokenRecord) -> None:
        """Atomically persist `record` with restrictive `0o600` file permissions."""
        payload = {
            "access_token": record.access_token.get_secret_value(),
            "created_at_utc": record.created_at_utc.astimezone(UTC).isoformat(),
            "expires_at_utc": record.expires_at_utc.astimezone(UTC).isoformat(),
            "plan": record.plan.value,
            "app_id_fingerprint": record.app_id_fingerprint,
        }
        _write_private_json(self._path, payload, label="token")

    def load(self) -> FyersTokenRecord | None:
        """Load token record, rejecting world/group-readable permission modes."""
        raw = _read_private_json(self._path, label="token")
        if raw is None:
            return None
        try:
            return FyersTokenRecord.model_validate(raw)
        except ValidationError as exc:
            raise ProviderAuthenticationError(
                f"Stored FYERS token file is unreadable or malformed ({type(exc).__name__})."
            ) from None


class FileAuthStateStore:
    """Secure file-backed single-use OAuth CSRF state store enforcing 0600 permissions."""

    def __init__(self, path: Path) -> None:
        self._path = path

    @property
    def path(self) -> Path:
        """Return target pending auth state file path."""
        return self._path

    def save(self, record: PendingAuthStateRecord) -> None:
        """Atomically persist pending CSRF `record` with `0o600` file permissions."""
        payload = {
            "state": record.state.get_secret_value(),
            "created_at_utc": record.created_at_utc.astimezone(UTC).isoformat(),
            "expires_at_utc": record.expires_at_utc.astimezone(UTC).isoformat(),
        }
        _write_private_json(self._path, payload, label="auth state")

    def load(self) -> PendingAuthStateRecord | None:
        """Load pending CSRF state record, rejecting overly permissive permissions."""
        raw = _read_private_json(self._path, label="auth state")
        if raw is None:
            return None
        try:
            return PendingAuthStateRecord.model_validate(raw)
        except ValidationError as exc:
            raise ProviderAuthenticationError(
                f"Stored FYERS auth state file is unreadable or malformed ({type(exc).__name__})."
            ) from None

    def clear(self) -> None:
        """Remove consumed or expired pending auth state file if present."""
        try:
            self._path.unlink(missing_ok=True)
        except OSError as exc:
            raise ProviderAuthenticationError(
                f"Failed to clear FYERS auth state file ({type(exc).__name__})."
            ) from None


@dataclass(frozen=True)
class FyersAuthSession:
    """Manual OAuth authorization URL and CSRF state metadata."""

    authorization_url: str
    state: str
    redirect_uri: str
    expires_at_utc: datetime


class FyersAuthService:
    """FYERS API v3 individual-app authentication manager."""

    def __init__(
        self,
        *,
        app_id: SecretStr | None,
        secret_key: SecretStr | None,
        redirect_uri: str | None,
        plan: FyersPlan,
        token_store: FileTokenStore,
        transport: HttpTransport,
        auth_state_store: FileAuthStateStore | None = None,
        auth_state_ttl_s: float = 600.0,
        api_base_url: str = "https://api-t1.fyers.in",
        timeout_s: float = 15.0,
        now_fn: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if auth_state_ttl_s <= 0:
            raise ValueError("auth_state_ttl_s must be positive.")
        self._app_id = app_id
        self._secret_key = secret_key
        self._redirect_uri = redirect_uri
        self._plan = plan
        self._token_store = token_store
        self._auth_state_store = auth_state_store or FileAuthStateStore(
            token_store.path.with_name(f"{token_store.path.stem}.auth_state.json")
        )
        self._auth_state_ttl_s = auth_state_ttl_s
        self._transport = transport
        self._api_base_url = api_base_url.rstrip("/")
        self._timeout_s = timeout_s
        self._now_fn = now_fn

    def _require_credentials(self) -> tuple[SecretStr, SecretStr, str]:
        if self._app_id is None or self._secret_key is None:
            raise ProviderAuthenticationError(
                "Missing FYERS credentials. Configure QUANTEDGE_FYERS_APP_ID and "
                "QUANTEDGE_FYERS_SECRET_KEY in your local `.env`."
            )
        if not self._redirect_uri or not self._redirect_uri.startswith("https://"):
            raise ProviderAuthenticationError(
                "Missing or invalid QUANTEDGE_FYERS_REDIRECT_URI (must start with https://)."
            )
        return self._app_id, self._secret_key, self._redirect_uri

    def start_authorization(self, *, state: str | None = None) -> FyersAuthSession:
        """Generate the manual browser login URL and persist a single-use expiring CSRF `state`."""
        app_id, _, redirect_uri = self._require_credentials()
        csrf_state = state.strip() if state is not None else secrets.token_urlsafe(24)
        if not csrf_state or len(csrf_state) < 8:
            raise ProviderAuthenticationError("Authorization state must be at least 8 characters.")
        now_utc = self._now_fn().astimezone(UTC)
        expires_at_utc = now_utc + timedelta(seconds=self._auth_state_ttl_s)
        self._auth_state_store.save(
            PendingAuthStateRecord(
                state=SecretStr(csrf_state),
                created_at_utc=now_utc,
                expires_at_utc=expires_at_utc,
            )
        )
        query = urllib.parse.urlencode(
            {
                "client_id": app_id.get_secret_value(),
                "redirect_uri": redirect_uri,
                "response_type": "code",
                "state": csrf_state,
            }
        )
        url = f"{self._api_base_url}/api/v3/generate-authcode?{query}"
        return FyersAuthSession(
            authorization_url=url,
            state=csrf_state,
            redirect_uri=redirect_uri,
            expires_at_utc=expires_at_utc,
        )

    def extract_auth_code_from_redirect(
        self,
        redirected_url: str,
        *,
        expected_state: str | None = None,
    ) -> SecretStr:
        """Validate redirect URL & persisted CSRF state (expiry + single-use) and extract code."""
        parsed = urllib.parse.urlparse(redirected_url.strip())
        if parsed.scheme != "https" or not parsed.netloc:
            raise ProviderAuthenticationError("Redirected URL must be a valid https:// URL.")
        if self._redirect_uri is not None:
            expected_parsed = urllib.parse.urlparse(self._redirect_uri)
            if (parsed.netloc, parsed.path) != (expected_parsed.netloc, expected_parsed.path):
                raise ProviderAuthenticationError(
                    "Redirected URL host/path does not match QUANTEDGE_FYERS_REDIRECT_URI."
                )

        pending = self._auth_state_store.load()
        if pending is None:
            raise ProviderAuthenticationError(
                "No pending FYERS authorization state found or state has already been used. "
                "Re-run `quantedge fyers-auth-url`."
            )

        now_utc = self._now_fn().astimezone(UTC)
        if now_utc >= pending.expires_at_utc:
            self._auth_state_store.clear()
            raise ProviderAuthenticationError(
                "FYERS authorization state has expired. Re-run `quantedge fyers-auth-url`."
            )

        persisted_state = pending.state.get_secret_value()
        if expected_state is not None and not secrets.compare_digest(
            expected_state, persisted_state
        ):
            raise ProviderAuthenticationError(
                "Expected state does not match active pending authorization session (CSRF check)."
            )

        params = urllib.parse.parse_qs(parsed.query)
        returned_state = (params.get("state") or [""])[0]
        if not returned_state or not secrets.compare_digest(returned_state, persisted_state):
            raise ProviderAuthenticationError("Authorization redirect state mismatch (CSRF check).")

        status = (params.get("s") or [""])[0]
        if status and status.lower() != "ok":
            raise ProviderAuthenticationError("FYERS authorization redirect reported failure.")

        raw_code = (params.get("auth_code") or params.get("code") or [""])[0].strip()
        if not raw_code:
            raise ProviderAuthenticationError(
                "Authorization redirect URL did not contain an auth_code/code parameter."
            )
        # Single-use guarantee: consume pending state once validated code is extracted.
        self._auth_state_store.clear()
        return SecretStr(raw_code)

    def exchange_auth_code(self, auth_code: SecretStr) -> AuthenticationState:
        """Exchange a single-use `auth_code` for a daily `access_token` (no automatic retries)."""
        app_id, secret_key, _ = self._require_credentials()
        code_val = auth_code.get_secret_value().strip()
        if not code_val:
            raise ProviderAuthenticationError("Authorization code must not be empty.")

        app_id_hash = compute_app_id_hash(app_id, secret_key)
        url = f"{self._api_base_url}/api/v3/validate-authcode"
        try:
            response = self._transport.request(
                "POST",
                url,
                headers={"Content-Type": "application/json"},
                json_body={
                    "grant_type": "authorization_code",
                    "appIdHash": app_id_hash,
                    "code": code_val,
                },
                timeout_s=self._timeout_s,
            )
        except ProviderNetworkError:
            raise
        except Exception as exc:
            raise ProviderAuthenticationError(
                f"Authorization exchange failed ({type(exc).__name__})."
            ) from None

        try:
            payload = json.loads(response.body_text)
        except json.JSONDecodeError:
            raise ProviderResponseError(
                f"Malformed JSON from FYERS validate-authcode (HTTP {response.status_code})."
            ) from None

        if not isinstance(payload, dict):
            raise ProviderResponseError(
                "Unexpected non-object payload from FYERS validate-authcode."
            )

        if response.status_code != 200 or payload.get("s") != "ok":
            code = payload.get("code", response.status_code)
            raise ProviderAuthenticationError(
                f"FYERS auth-code exchange rejected (code={code}). Re-authorize manually."
            )

        raw_token = str(payload.get("access_token", "")).strip()
        if not raw_token:
            raise ProviderResponseError("FYERS validate-authcode succeeded without access_token.")

        now_utc = self._now_fn().astimezone(UTC)
        expires_utc = compute_fyers_daily_expiry_utc(now_utc)
        record = FyersTokenRecord(
            access_token=SecretStr(raw_token),
            created_at_utc=now_utc,
            expires_at_utc=expires_utc,
            plan=self._plan,
            app_id_fingerprint=_fingerprint(app_id),
        )
        self._token_store.save(record)
        return self.auth_state()

    def auth_state(self) -> AuthenticationState:
        """Inspect local credentials and persisted token state without making network calls."""
        redirect_ok = bool(self._redirect_uri and self._redirect_uri.startswith("https://"))
        try:
            record = self._token_store.load()
        except ProviderAuthenticationError as exc:
            return AuthenticationState(
                provider="fyers",
                status=AuthStatus.INVALID,
                redirect_uri_configured=redirect_ok,
                token_file_configured=self._token_store.path.is_file(),
                detail=str(exc),
            )

        if record is None:
            return AuthenticationState(
                provider="fyers",
                status=AuthStatus.UNAUTHENTICATED,
                redirect_uri_configured=redirect_ok,
                token_file_configured=False,
                detail="No persisted FYERS access token found.",
            )

        if self._app_id is not None and record.app_id_fingerprint != _fingerprint(self._app_id):
            return AuthenticationState(
                provider="fyers",
                status=AuthStatus.INVALID,
                authenticated_at_utc=record.created_at_utc,
                expires_at_utc=record.expires_at_utc,
                redirect_uri_configured=redirect_ok,
                token_file_configured=True,
                detail="Stored token belongs to a different FYERS App ID.",
            )

        now_utc = self._now_fn().astimezone(UTC)
        if now_utc >= record.expires_at_utc:
            return AuthenticationState(
                provider="fyers",
                status=AuthStatus.EXPIRED,
                authenticated_at_utc=record.created_at_utc,
                expires_at_utc=record.expires_at_utc,
                redirect_uri_configured=redirect_ok,
                token_file_configured=True,
                detail="FYERS daily access token has expired (post-06:30 IST).",
            )

        return AuthenticationState(
            provider="fyers",
            status=AuthStatus.AUTHENTICATED,
            authenticated_at_utc=record.created_at_utc,
            expires_at_utc=record.expires_at_utc,
            redirect_uri_configured=redirect_ok,
            token_file_configured=True,
            detail="Valid local FYERS access token present (connectivity not verified).",
        )

    def get_authorization_header(self) -> SecretStr:
        """Return `app_id:access_token` Authorization header value or fail closed."""
        app_id, _, _ = self._require_credentials()
        state = self.auth_state()
        if state.status != AuthStatus.AUTHENTICATED:
            raise ProviderAuthenticationError(
                f"FYERS authentication is {state.status.value}: {state.detail}"
            )
        record = self._token_store.load()
        if record is None:
            raise ProviderAuthenticationError("Stored FYERS token missing.")
        return SecretStr(f"{app_id.get_secret_value()}:{record.access_token.get_secret_value()}")
