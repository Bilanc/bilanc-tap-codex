from urllib.parse import quote

import backoff
import requests

NANGO_API_URL = "https://api.nango.dev"
NANGO_REQUEST_TIMEOUT = 30
DEFAULT_PROVIDER_CONFIG_KEY = "openai"


class NangoServerError(Exception):
    pass


class NangoError(Exception):
    pass


def uses_nango(config):
    return bool(config.get("nango_secret_key") and config.get("nango_connection_id"))


def nango_error_details(response):
    try:
        error = response.json().get("error")
    except (ValueError, AttributeError):
        error = None
    if isinstance(error, dict):
        details = ": ".join(
            str(part) for part in (error.get("code"), error.get("message")) if part
        )
        if details:
            return details
    if isinstance(error, str) and error:
        return error
    return (response.reason or "").strip() or f"HTTP {response.status_code}"


@backoff.on_exception(
    backoff.expo,
    (requests.Timeout, requests.ConnectionError, NangoServerError),
    max_tries=5,
    factor=2,
)
def fetch_nango_connection(config):
    provider_config_key = (
        config.get("nango_provider_config_key") or DEFAULT_PROVIDER_CONFIG_KEY
    )
    response = requests.get(
        f"{NANGO_API_URL}/connection/{quote(config['nango_connection_id'], safe='')}",
        headers={"Authorization": f"Bearer {config['nango_secret_key']}"},
        params={"provider_config_key": provider_config_key},
        timeout=NANGO_REQUEST_TIMEOUT,
    )
    if response.status_code >= 500:
        raise NangoServerError(
            f"Nango returned {response.status_code}: {nango_error_details(response)}"
        )
    if not response.ok:
        raise NangoError(
            f"Nango returned {response.status_code} for connection "
            f"{config['nango_connection_id']} ({provider_config_key}): "
            f"{nango_error_details(response)}"
        )
    return response.json()


def nango_api_key(config):
    credentials = fetch_nango_connection(config).get("credentials") or {}
    api_key = credentials.get("apiKey")
    if not api_key:
        raise NangoError(
            f"Nango connection {config['nango_connection_id']} has no API key"
        )
    return api_key
