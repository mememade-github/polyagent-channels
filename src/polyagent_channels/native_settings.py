"""Read native JSON documents without silently dropping user settings."""
import json
import math

from polyagent_channels.codex_config import SetupError


def settings_document(path):
    if path.is_symlink():
        raise SetupError('Refusing symlink destination')
    if not path.exists():
        return {}
    content = path.read_text(encoding='utf-8')
    try:
        return parse_document(content)
    except ValueError as error:
        raise SetupError(f'Cannot read settings at {path}. {error}. Preserving the file.') from None


def parse_document(content):
    value = json.loads(content, object_pairs_hook=unique_mapping,
                       parse_float=finite_number, parse_constant=finite_number)
    if not isinstance(value, dict):
        raise ValueError('Expected a JSON object')
    return value


def unique_mapping(pairs):
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError('Duplicate JSON key')
    return result


def finite_number(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError('Non-finite JSON number')
    return value
