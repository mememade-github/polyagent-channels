"""Read native JSON documents without silently dropping user settings."""
import json
import math
import os
from pathlib import Path
import shlex

from polyagent_channels.codex_config import SetupError


def canonical_path(path):
    path = Path(path).expanduser().absolute()
    if path.is_symlink() or any(parent.is_symlink() for parent in path.parents):
        raise SetupError('Refusing symlink path')
    return Path(os.path.abspath(path))


def wrapper_content(interpreter, root):
    return ('#!/bin/sh\n# polyagent-channels managed wrapper\nexec ' +
            shlex.join([str(interpreter), str(root / 'harness.pyz'), '--config',
                        str(root / 'config.json')]) + ' "$@"\n').encode()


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
