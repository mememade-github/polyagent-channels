"""Build the client archive with pinned pure-Python dependencies."""
import argparse
import ast
import importlib.metadata as metadata
import re
from pathlib import Path
import tomllib
import zipfile

PACKAGES = ('httpx', 'httpcore', 'h11', 'certifi', 'idna', 'anyio', 'typing-extensions',
            'websockets', 'async-timeout', 'exceptiongroup', 'tomli')
SOURCES = ('__init__.py', 'cli.py', 'exchange.py', 'notification.py', 'client_config.py', 'identity.py', 'membership.py', 'setup.py',
           'native_settings.py', 'agy_config.py', 'claude_config.py', 'codex_config.py', 'codex_git.py',
           'state_cleanup.py', 'stdio_tools.py', 'supervision.py', 'codex_listen.py')
ENTRY = '''import sys
if sys.argv[1:2] and sys.argv[1] in ('plan', 'install', 'uninstall', 'address'):
    from polyagent_channels.setup import main
    sys.exit(main())
from polyagent_channels.cli import main
main()
'''


def build(output, root):
    pins = dict(re.findall(r'^([\w-]+)==([^\s;]+)', (root / 'requirements.lock').read_text(), re.M))
    with zipfile.ZipFile(output, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr('__main__.py', ENTRY)
        archive.writestr('POLYAGENT-HARNESS', '1\n')
        archive.writestr(version_member(root), project_version(root))
        archive.write(root / 'LICENSE', 'LICENSE')
        for name in SOURCES:
            archive.write(root / 'src/polyagent_channels' / name, 'polyagent_channels/' + name)
        for name in PACKAGES:
            distribution = metadata.distribution(name)
            if distribution.version != pins[name]:
                raise ValueError('Client distribution differs from lock: ' + name)
            files = distribution.files
            if not files:
                raise ValueError('Missing distribution records: ' + name)
            licenses = [file for file in files if 'license' in str(file).lower() or 'copying' in str(file).lower()]
            if not licenses:
                raise ValueError('Missing dependency license: ' + name)
            for file in files:
                path = str(file)
                if path.startswith(('/', '../')) or path.endswith(('.pyc', '.pyo', '.so', '.pyd')) or '/__pycache__/' in path:
                    continue
                if '.dist-info/' in path and file.name not in ('METADATA', 'WHEEL', 'RECORD', 'top_level.txt', 'entry_points.txt') and file not in licenses:
                    continue
                # Distribution records provide package resources, including certifi's CA bundle.
                source = Path(distribution.locate_file(file))
                if not source.is_file():
                    raise ValueError('Missing client resource: ' + name + '/' + path)
                archive.write(source, path)


def project_version(root):
    """The archive reports the version that pyproject.toml, its only owner, names at build time."""
    version = tomllib.loads((root / 'pyproject.toml').read_text(encoding='utf-8'))['project']['version']
    if not isinstance(version, str) or not version.strip():
        raise ValueError('pyproject.toml project.version must be a nonblank string')
    return version


def version_member(root):
    """cli.VERSION_MEMBER, its only owner, read from the tree being archived, never from an installed copy."""
    tree = ast.parse((root / 'src/polyagent_channels/cli.py').read_text(encoding='utf-8'))
    values = [node.value for node in tree.body
              if isinstance(node, ast.Assign) and assigned_names(node) == ['VERSION_MEMBER']]
    literals = [value.value for value in values if isinstance(value, ast.Constant) and isinstance(value.value, str)]
    if len(values) == 1 and literals and literals[0].strip():
        return literals[0]
    raise ValueError('src/polyagent_channels/cli.py must assign VERSION_MEMBER one nonblank string')


def assigned_names(node):
    return [getattr(target, 'id', None) for target in node.targets]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    options = parser.parse_args()
    build(options.output, Path(__file__).resolve().parents[1])
