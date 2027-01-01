"""Shared client root, service URL configuration, key paths and JSON document encoding."""
import json
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_SERVICE_URL = 'http://127.0.0.1:18765'
DEFAULT_ROOT = '.local/share/polyagent-channels'
SESSION_VARIABLES = {'claude': 'CLAUDE_CODE_SESSION_ID', 'codex': 'CODEX_THREAD_ID',
                     'agy': 'ANTIGRAVITY_CONVERSATION_ID'}
CLIENT_PROCESS_VARIABLES = {'claude': 'CLAUDE_PID', 'agy': 'AGY_PID'}
TRANSPORT_TRUST = 'Use a trusted network or TLS.'
SESSION_RESTART = 'Start a new session in this project'
SERVICE_URL_FORM = ('scheme://host[:port][/path], where scheme is http or https and path is segments of letters, '
                    'digits and ._~- (none empty, . or ..), with no user information, query, fragment, space or control character')
# The path of SERVICE_URL_FORM and an optional trailing slash; unreserved characters only, so a proxy and the
# client read the same path.
SERVICE_PATH = re.compile(r'(/(?!\.\.?(?:/|$))[A-Za-z0-9._~-]+)*/?')
# urlsplit strips outer controls and spaces, drops tabs and line breaks and reads ? and # as delimiters,
# so the address is judged as written.
UNSPLIT_CHARACTERS = re.compile('[?#\x00-\x20\x7f]')


def absolute_path(value):
    expanded = Path(value).expanduser()
    return expanded.absolute()


def default_root():
    """Resolve the client root at call time."""
    configured = os.getenv('CHANNEL_ROOT')
    if configured:
        return absolute_path(configured)
    return absolute_path(Path.home() / DEFAULT_ROOT)


def installation_root(config):
    if config:
        return absolute_path(config).parent
    return default_root()


def json_bytes(data):
    text = json.dumps(data, indent=2, ensure_ascii=False) + '\n'
    return text.encode()


class ConfigError(ValueError):
    code = 'config_invalid'


class ConfigMissing(ConfigError):
    code = 'config_missing'


class ConfigUnreadable(ConfigError):
    code = 'config_unreadable'


class ConfigSchemaError(ConfigError):
    code = 'config_schema_invalid'


class ConfigJSONError(ConfigError):
    code = 'config_json_invalid'


class ConfigURLError(ConfigError):
    code = 'config_url_invalid'


def service_url(value):
    try:
        parsed = urlsplit(value)
        port = parsed.port
        if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password
                or UNSPLIT_CHARACTERS.search(value)
                or not SERVICE_PATH.fullmatch(parsed.path)):
            raise ConfigURLError()
    except (ValueError, TypeError):
        raise ConfigURLError() from None
    return value.rstrip('/')


def read_config(path):
    try:
        content = Path(path).read_text(encoding='utf-8')
    except FileNotFoundError:
        raise ConfigMissing() from None
    except OSError:
        raise ConfigUnreadable() from None
    except UnicodeError:
        raise ConfigJSONError() from None
    try:
        data = json.loads(content)
    except ValueError:
        raise ConfigJSONError() from None
    if not isinstance(data, dict) or set(data) != {'url'} or not isinstance(data['url'], str):
        raise ConfigSchemaError()
    return service_url(data['url'])


def config_option(options):
    """Keep the same installation root in child processes, even for paths starting with a dash."""
    if options.config:
        return ['--config=' + options.config]
    return []


def selected_address(config, override):
    """Validate the installation even with an override. Only installed addresses follow file changes."""
    installed = None
    if config:
        installed = read_config(config)
    if override is not None:
        return service_url(override), None
    if installed is not None:
        return installed, config
    return service_url(os.getenv('CHANNEL_URL', DEFAULT_SERVICE_URL)), None


def apply_config(options):
    root = installation_root(options.config)
    options.url, options.address_file = selected_address(options.config, options.url_override)
    if options.key_file is None:
        options.key_file = str(root / '.env/channel.key')
    if options.state_dir is None:
        options.state_dir = str(root / 'state')
