"""Runtime configuration for Switchboard Nine."""

from __future__ import annotations

from urllib.parse import urlsplit

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    public_base_url: str = ""
    port: int = 3121
    db_path: str = "./data/switchboard.db"

    vertex_adc_primary: str = ""
    vertex_adc_fallback: str = ""
    vertex_project_primary: str = ""
    vertex_project_fallback: str = ""
    google_cloud_project: str = ""
    vertex_model: str = "gemini-3.5-flash"
    vertex_fallback_model: str = "gemini-3.1-flash-lite"

    twilio_account_sid: str = ""
    twilio_auth_token: str = ""
    twilio_phone_number: str = ""
    require_twilio_signature: bool = True

    enable_outbound_calls: bool = False
    outbound_operator_token: str = ""
    allow_local_sim_origins: bool = False
    max_daily_outbound_calls: int = 20
    outbound_dest_cooldown_sec: int = 120
    outbound_rate_limit_max: int = 5
    outbound_rate_limit_window_sec: int = 300

    def validate_public_origin(self) -> None:
        """Fail before startup when Twilio needs a pinned HTTPS origin."""
        if not (self.require_twilio_signature or self.enable_outbound_calls):
            return
        error = "PUBLIC_BASE_URL must be an explicit HTTPS origin for Twilio signatures or outbound calls."
        base = self.public_base_url
        try:
            origin = urlsplit(base)
            port = origin.port
        except ValueError:
            raise ValueError(error) from None
        if (
            not base.startswith("https://") or not origin.hostname or port == 0
            or origin.username is not None or origin.path not in ("", "/")
            or any(c in base for c in "?#\\") or any(ord(c) <= 32 for c in base)
        ):
            raise ValueError(error)

    @property
    def ws_url(self) -> str:
        """Public WebSocket URL advertised in `<ConversationRelay>` TwiML."""
        base = self.public_base_url.rstrip("/")
        if not base:
            return ""
        if base.startswith("https://"):
            return "wss://" + base[len("https://") :] + "/ws/call"
        if base.startswith("http://"):
            return "ws://" + base[len("http://") :] + "/ws/call"
        return f"wss://{base}/ws/call"

    @property
    def connect_action_url(self) -> str:
        """Public HTTPS callback URL for `<Connect action=...>`."""
        return f"{self.public_base_url.rstrip('/')}/connect-action"

    def audio_url(self, filename: str) -> str:
        """Public URL for ConversationRelay `play` sound effect files."""
        return f"{self.public_base_url.rstrip('/')}/static/audio/{filename}"

    @property
    def twilio_rest_configured(self) -> bool:
        """Return True when outbound REST calls have valid Twilio credentials."""
        return bool(
            self.twilio_account_sid.startswith("AC")
            and len(self.twilio_auth_token) >= 16
            and self.twilio_phone_number.startswith("+")
        )
