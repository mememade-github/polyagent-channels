"""Read-only plan, shared-key client installation, a root's address change and conservative uninstall."""
import argparse
from contextlib import contextmanager, ExitStack
import fcntl
from functools import partial
import stat
import json
import os
import shlex
import sys
import tempfile
import zipfile
from pathlib import Path

from polyagent_channels import agy_config, claude_config
from polyagent_channels.claude_config import (CLAUDE_TOOL_RULE, PLAIN_CALLBACK_SECONDS, REPLACEABLE_WITH_FLAG,
                                              add_claude_tools, claude_settings, claude_settings_removed,
                                              claude_tool_registration, managed_binding, managed_wrapper_root,
                                              remove_hook_event, unregister_claude_tools)
from polyagent_channels.client_config import (SESSION_RESTART, SESSION_VARIABLES, ConfigError, default_root,
                                              json_bytes, read_config, service_url)
from polyagent_channels.identity import installation_name, validate_member_label
from polyagent_channels.native_settings import canonical_path, settings_document, wrapper_content
from polyagent_channels.state_cleanup import (digest, discard_command, prune_empty_directories,
                                              refuse_busy_session_locks, remaining_paths, remove_generated_state,
                                              remove_if_empty_command, remove_legacy_lock_files, unconfirmed_work,
                                              valid_diagnostic)

from polyagent_channels.codex_config import (CODEX_SETTING, SetupError, codex_block, codex_config,
                                             codex_config_removed, filtered_config, has_registration, is_immediate_unload,
                                             parsed_toml)
from polyagent_channels.codex_git import CodexGit, clone, filter_program

NATIVE_TRUST = "Accept the client's own folder trust prompt. Never write native trust records yourself."
TOOLS_READY = 'That session finds the channels tools by name and needs no further setup. A running client does not load new tools. '
NEXT_STEP = {'claude': (SESSION_RESTART + ', or resume this one. After a client update, start a new session to load '
                        'updated tool definitions; a resumed Claude conversation can keep previously loaded tool '
                        'definitions even after /compact. '
                        + TOOLS_READY + NATIVE_TRUST),
             'codex': (SESSION_RESTART + '. Codex applies project settings when it loads a session, so a session '
                       'still loaded on its shared server can keep its old settings: close it and wait about a minute before '
                       'resuming it. ' + TOOLS_READY + NATIVE_TRUST
                       + ' To start listening when every session opens, run codex features disable mcp_lazy_stdio_startup. '
                       'This starts every stdio MCP server of that Codex home when a session opens. '
                       'To restore lazy startup, run codex features enable mcp_lazy_stdio_startup.'),
             'agy': (SESSION_RESTART + ' with agy. Ask for mcp_channels_status on the first turn. Allow the native '
                     'background receiver and MCP tools when prompted. If tools are still loading, ask again on '
                     'the next turn. Check that reception is waiting. '
                     'Keep the local channels entries in .agents/hooks.json and .agents/mcp_config.json out of commits. '
                     + NATIVE_TRUST)}
UNINSTALL_NOTICE = ('Open sessions stop listening after their current receive or notice attempt ends; '
                    'their channels tools then report the removal. Unconfirmed messages stay recorded under '
                    'unconfirmed: reinstalling and resuming that session continues them.')
NATIVE_BINDING_PATHS = {'claude': '.claude/settings.local.json', 'codex': '.codex/config.toml',
                        'agy': agy_config.MCP_PATH}
ROOT_FILE_MODES = {'config.json': 0o600, 'harness.pyz': 0o600, 'bin/channels': 0o700}
LEGACY_CODEX_HOOKS = '.codex/hooks.json'
MANIFEST_FILE = 'install-manifest.json'
KEEP_NAME = object()


class ManifestInvalid(ValueError):
    """The installation record cannot be used; callers that must answer without it tell this from a refused path."""


def atomic_write(path, content, mode=None, *, prefix='.channels-', temporary_dir=None):
    """Replace a file whole; an existing file keeps its mode, a new one is private unless MODE says otherwise."""
    if path.is_symlink():
        raise SetupError('Refusing symlink destination')
    if mode is None:
        mode = stat.S_IMODE(path.stat().st_mode) if path.exists() else 0o600
    descriptor, temporary = tempfile.mkstemp(dir=temporary_dir or path.parent, prefix=prefix)
    try:
        with os.fdopen(descriptor, 'wb') as output:
            output.write(content)
            output.flush()
            os.fsync(output.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def is_same_directory(path, descriptor):
    try:
        return os.path.samestat(os.stat(path), os.fstat(descriptor))
    except FileNotFoundError:
        return False


@contextmanager
def directory_lock(path, operation):
    """Lock a directory itself: no lock file exists, so removal has none to delete while it is held."""
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, operation)
        # A removal may have deleted the directory while this process waited for it.
        if not is_same_directory(path, descriptor):
            raise SetupError('Installation in use; try again')
        yield
    finally:
        os.close(descriptor)


def command_lock(root):
    """Short commands can share the installation and wait for changes to finish."""
    return directory_lock(canonical_path(root), fcntl.LOCK_SH)


@contextmanager
def installation_lock(root):
    """Changing an installation requires immediate exclusive access."""
    with ExitStack() as locks:
        enter_installation_lock(locks, canonical_path(root))
        yield


def enter_installation_lock(locks, path):
    """Only acquisition can diagnose contention. An operation can itself raise BlockingIOError."""
    try:
        locks.enter_context(directory_lock(path, fcntl.LOCK_EX | fcntl.LOCK_NB))
    except BlockingIOError:
        raise SetupError('Installation in use; finish running channel commands before changing the installation') from None


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('plan', 'install', 'uninstall', 'address'))
    parser.add_argument('--url', help="Service address; for address, the root's new address")
    parser.add_argument('--target', type=Path, default=default_root())
    parser.add_argument('--client', choices=tuple(SESSION_VARIABLES))
    parser.add_argument('--project', type=Path, default=Path.cwd())
    parser.add_argument('--key-file', type=Path)
    label = parser.add_mutually_exclusive_group()
    label.add_argument('--name', type=installation_name, help='Display name for this project and client')
    label.add_argument('--keep-name', dest='name', action='store_const', const=KEEP_NAME,
                       help='Require a saved binding for this project and client and retain its name')
    parser.add_argument('--purge-key', action='store_true')
    parser.add_argument('--replace', action='store_true')
    options = parser.parse_args(arguments)
    if options.action in ('plan', 'install') and (not options.url or not options.client):
        parser.error('plan/install require --url and --client')
    if options.action == 'address' and not options.url:
        parser.error('address requires --url')
    try:
        ACTIONS.get(options.action, execute)(options)
    except ConfigError as error:
        print('channel setup failed: ' + error.code, file=sys.stderr)
        return 1
    except SetupError as error:
        print('channel setup failed: ' + str(error), file=sys.stderr)
        return 1
    except Exception as error:
        print('channel setup failed: ' + type(error).__name__ + ' (check paths and settings)', file=sys.stderr)
        return 1
    return 0


def change_address(options):
    """Point every project and client of a root at another service. Tool calls read config.json each time and
    receivers at each cycle, so running sessions follow without reinstall or restart. Receivers hold no installer
    lock; a running channel command does, and the change then fails with Installation in use."""
    root = canonical_path(options.target)
    url = service_url(options.url)
    config = root / 'config.json'
    # A root without a configuration is refused before anything is locked or written.
    read_config(config)
    with installation_lock(root):
        previous = read_config(config)
        content = config_content(url)
        manifest = manifest_data(root)
        atomic_write(config, content)
        record_address(root, manifest, content)
    print(json.dumps({'action': 'address', 'root': str(root), 'previous': previous, 'url': url}))


def record_address(root, manifest, content):
    """The manifest keeps config.json's digest so that the last uninstall removes it as the product's own file."""
    files = manifest['files']
    if 'config.json' not in files:
        return
    files['config.json'] = digest(content)
    write_manifest(root, manifest)


def config_content(url):
    """The bytes of a root's config.json for the service address URL."""
    return (json.dumps({'url': url}) + '\n').encode()


def write_manifest(root, manifest, mode=None):
    atomic_write(root / MANIFEST_FILE, (json.dumps(manifest, indent=2) + '\n').encode(), mode)


ACTIONS = {'address': change_address}


def address_command(root):
    """The address command for ROOT, runnable from any directory once NEW_URL is replaced."""
    return shlex.join(['python3', str(root / 'harness.pyz'), 'address', '--target', str(root), '--url', 'NEW_URL'])


def native_binding(project, client):
    return canonical_path(project / NATIVE_BINDING_PATHS[client])


def binding_command(root, client):
    """The Claude hook or the MCP command registered in the project."""
    return shlex.join([str(root / 'bin/channels'), '--client', client, 'hook' if client == 'claude' else 'mcp'])


def native_resume_command(client, project, session_id=None):
    from polyagent_channels.exchange import validate_session_id
    name = SESSION_VARIABLES.get(client)
    current = os.getenv(name) if name else None
    if not current or (session_id is not None and session_id != current):
        return None
    try:
        validate_session_id(current)
    except ValueError:
        return None
    arguments = [client, {'claude': '--resume', 'codex': 'resume', 'agy': '--conversation'}[client], current]
    return shlex.join(['cd', '--', str(project)]) + ' && ' + shlex.join(arguments)


def binding_record(root, project, client):
    return {'project': str(project), 'client': client, 'path': str(project / NATIVE_BINDING_PATHS[client]),
            'command': binding_command(root, client)}


def recorded_bindings(manifest, project, client):
    return [item for item in manifest['hooks'] if (item['project'], item['client']) == (str(project), client)]


def installed_project(root, project, client):
    """Return the deepest installed project containing PROJECT, or None when none applies."""
    return containing_project(installed_manifest(root), project, client)


def containing_project(manifest, project, client):
    binding = containing_binding(manifest, project, client)
    if binding is None:
        return None
    return Path(binding['project'])


def installed_binding(root, project, client):
    """Return the record of the deepest installed project containing PROJECT, or None when none applies."""
    return containing_binding(installed_manifest(root), project, client)


def containing_binding(manifest, project, client):
    enclosing = (project, *project.parents)
    containing = [item for item in manifest['hooks']
                  if item['client'] == client and Path(item['project']) in enclosing]
    return max(containing, key=lambda item: len(Path(item['project']).parts), default=None)


def installed_manifest(root):
    """Return the manifest with records that select an installation. One that cannot be used fails, because reading it
    as no installation would make a command skip the project's topics and a receiver end as uninstalled."""
    try:
        manifest = manifest_data(root)
        validate_bindings(manifest['hooks'])
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError) as error:
        raise ManifestInvalid('session_manifest_invalid') from error
    return manifest


def validate_bindings(bindings):
    for binding in bindings:
        validate_binding(binding)


def validate_binding(binding):
    """The fields that select an installation and name it; inspect_binding compares the others. A record may have no
    name. The service refuses a name that breaks its rule only after a command has changed the topics."""
    if binding['client'] not in SESSION_VARIABLES or not Path(binding['project']).is_absolute():
        raise ValueError('Invalid installed project')
    if 'name' in binding:
        validate_member_label(binding['name'], 'name')


def claude_binding_mismatch(path, root):
    return claude_config.binding_mismatch(path, binding_command(root, 'claude'))


def codex_binding_mismatch(path, root):
    content = path.read_bytes().decode('utf-8')
    if not has_registration(content, root / 'bin/channels'):
        return 'mcp', 'block_mismatch'
    return None if is_immediate_unload(parsed_toml(content, path).get('thread_unload_delay_secs')) else ('mcp', 'unload_setting_mismatch')


BINDING_MISMATCH = {'claude': claude_binding_mismatch, 'codex': codex_binding_mismatch, 'agy': agy_config.mismatch}


def invalid_binding(record, mismatch):
    event, reason = mismatch
    result = {**record, 'status': 'hook_invalid', 'event': event, 'reason': reason}
    if record['client'] == 'agy' and event == 'SessionStart':
        path = Path(record['path'])
        result['path'] = str(path.with_name(agy_config.HOOKS_FILE))
    return result


def hook_binding_status(root, project, client):
    """Inspect this project/client's installation record and native binding without changing either."""
    try:
        manifest = installed_manifest(root)
    except ManifestInvalid:
        return unusable_manifest_status(root, project, client)
    return recorded_binding_status(root, manifest, project, client)


def recorded_binding_status(root, manifest, project, client):
    """The binding status by a MANIFEST already read, so that a caller can also take the project from that reading. An
    installation of a parent directory does not count as one of PROJECT."""
    record = binding_record(root, project, client)
    try:
        return inspect_binding(root, record, recorded_bindings(manifest, project, client))
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return unusable_binding(record)


def unusable_manifest_status(root, project, client):
    """The binding status while the manifest cannot be used: PROJECT is the location asked about, not a known owner."""
    return {**unusable_binding(binding_record(root, project, client)), 'path': str(root / MANIFEST_FILE)}


def unusable_binding(record):
    return {**record, 'status': 'hook_invalid', 'reason': 'binding_unreadable_or_invalid'}


def inspect_binding(root, record, bindings):
    path = canonical_path(record['path'])
    result = {**record, 'status': 'hook_missing', 'reason': 'project_client_not_installed'}
    if not bindings:
        return result
    if len(bindings) != 1 or not binding_record_matches(bindings[0], record):
        return {**result, 'status': 'hook_invalid', 'reason': 'manifest_binding_mismatch'}
    if not path.is_file():
        return {**result, 'reason': 'binding_file_missing'}
    check = BINDING_MISMATCH[record['client']]
    mismatch = check(path, root)
    if mismatch:
        return invalid_binding(record, mismatch)
    if managed_wrapper_root(root / 'bin/channels') != str(root):
        return {**result, 'status': 'hook_invalid', 'reason': 'wrapper_mismatch'}
    return {**result, 'status': 'installed', 'reason': None}


def binding_record_matches(recorded, expected):
    return {key: recorded.get(key) for key in expected} == expected


def execute(options):
    root = canonical_path(options.target)
    project = canonical_path(options.project)
    clients = list(SESSION_VARIABLES)
    if options.client:
        clients = [options.client]
    # A mistyped --project must not become a new directory tree. Uninstall creates nothing, so it skips this check.
    if options.action != 'uninstall' and not project.is_dir():
        raise SetupError(f'Project directory {project} does not exist or is not a directory; pass an existing --project')
    if options.action == 'plan':
        return install(options, root, project)
    with ExitStack() as stack:
        repository = clone(project) if 'codex' in clients else None
        git_binding = CodexGit(*repository, project, root / 'bin/channels') if repository else None
        if git_binding:
            stack.enter_context(directory_lock(git_binding.common, fcntl.LOCK_EX))
            git_binding.refuse_stale_driver()
        enabled, filter_notice = (False, '')
        if git_binding and options.action == 'install':
            enabled, filter_notice = git_binding.preflight()
        if options.action == 'install':
            if git_binding:
                git_binding.cleanup_metadata_temps()
            common = git_binding.common if git_binding else None
            return install_locked(options, root, project, stack, git_binding if enabled else None, filter_notice, common)
        lock_setup_directories(stack, root, project, git_binding.common if git_binding else None)
        if not root.is_dir() or not any(root.iterdir()):
            if git_binding and git_binding.has_filter_metadata():
                raise SetupError(f'The client root {root} is missing and its local Git filter remains. '
                                 f'Reinstall for this project with the same --target {shlex.quote(str(root))}, then uninstall.')
            remove_empty_root(root)
            return report_nothing_installed(root, project)
        if git_binding:
            git_binding.cleanup_metadata_temps()
        stack.enter_context(installation_lock(root))
        uninstall(options, root, project, clients, git_binding)


def lock_setup_directories(stack, root, project, common):
    # Installers wait on these directories; a directory shared by both paths is locked only once.
    for directory in sorted({root.parent, project} - {common}):
        if directory.is_dir():
            stack.enter_context(directory_lock(directory, fcntl.LOCK_EX))


def remove_empty_root(root):
    if root.is_dir() and not any(root.iterdir()):
        root.rmdir()


def install_locked(options, root, project, stack, git_binding, filter_notice, common):
    source = canonical_path(sys.argv[0])
    program = filter_program(source) if git_binding and source.suffix == '.pyz' and archive_owned(source) else None
    root.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_setup_directories(stack, root, project, common)
    existing = reusable_binding(options, root, project)
    already_installed = existing is not None and filter_matches(git_binding, root, project, program)
    if already_installed and git_binding:
        git_binding.cleanup_binding_temps()
        git_binding.refresh()
        git_binding.check_driver_config()
    if already_installed:
        print(json.dumps({'action': 'install', 'status': 'already_installed', 'root': str(root),
                          'name': existing.get('name'),
                          'binding': str(native_binding(project, options.client)),
                          'resume_command': native_resume_command(options.client, project),
                          'next_step': next_step(options.client, filter_notice)}))
        return
    created_root = not root.exists()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    if created_root:
        stack.callback(remove_empty_root, root)
    stack.enter_context(installation_lock(root))
    install(options, root, project, git_binding, program, filter_notice)


def filter_matches(git_binding, root, project, program):
    if not git_binding:
        return True
    wrapper = root / 'bin/channels'
    if not git_binding.ready(program):
        return False
    binding = native_binding(project, 'codex')
    return filtered_config(binding, wrapper, ()) == binding.read_bytes()


def next_step(client, filter_notice):
    return ' '.join(part for part in (NEXT_STEP[client], filter_notice) if part)


def manifest_data(root):
    path = canonical_path(root / MANIFEST_FILE)
    try:
        content = path.read_text()
    except (FileNotFoundError, NotADirectoryError):
        # Only the read tells absence: a receiver holds no lock while the last uninstall removes the file.
        return {'version': 1, 'files': {}, 'hooks': []}
    data = json.loads(content)
    if data.get('version') != 1 or not isinstance(data.get('files'), dict) or not isinstance(data.get('hooks'), list):
        raise SetupError('Invalid ownership manifest; preserving installation')
    return data


def archive_owned(path):
    try:
        with zipfile.ZipFile(path) as archive:
            return archive.read('POLYAGENT-HARNESS') == b'1\n'
    except (OSError, KeyError, zipfile.BadZipFile):
        return False


def protected_key(path):
    path = canonical_path(path)
    details = path.stat()
    if not stat.S_ISREG(details.st_mode) or details.st_mode & 0o077 or path.parent.stat().st_mode & 0o077:
        raise SetupError('Key file and parent must be private (0600/0700)')
    content = path.read_bytes()
    if not content.strip():
        raise SetupError('Key file is empty')
    return content


def reusable_binding(options, root, project):
    """Reuse an unchanged installation without interrupting shared CLI users."""
    try:
        return matching_binding(options, root, project)
    except claude_config.RegistryError:
        raise
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None


def matching_binding(options, root, project):
    manifest = manifest_data(root)
    if not root_installation_matches(root, options.url, manifest):
        return None
    client = options.client
    record = binding_record(root, project, client)
    bindings = recorded_bindings(manifest, project, client)
    inspection = inspect_binding(root, record, bindings)
    if inspection['status'] != 'installed':
        return None
    binding = bindings[0]
    if planned_name(options.name, binding, root) != binding.get('name'):
        return None
    matches = CLIENT_INSTALLATION_MATCHERS[client]
    if matches(binding, root / 'bin/channels') and key_matches(root, options.key_file):
        return binding
    return None


def claude_installation_matches(binding, wrapper):
    project = Path(binding['project'])
    return claude_tool_registration(project, wrapper) == 'owned'


def codex_installation_matches(binding, wrapper):
    path = Path(binding['path'])
    updated, _ = codex_config(path, wrapper)
    if updated != path.read_bytes():
        return False
    project = Path(binding['project'])
    return legacy_hooks_update(project, wrapper) is None


CLIENT_INSTALLATION_MATCHERS = {
    'claude': claude_installation_matches,
    'codex': codex_installation_matches,
    'agy': agy_config.record_matches,
}


def key_matches(root, key_file):
    key = canonical_path(root / '.env/channel.key')
    directory = key.parent
    details = directory.stat()
    if stat.S_IMODE(details.st_mode) != 0o700:
        return False
    if key_file:
        return key.is_file() and protected_key(key) == protected_key(key_file)
    if key.exists():
        protected_key(key)
    return True


def root_installation_matches(root, url, manifest):
    source = canonical_path(sys.argv[0])
    if source.suffix != '.pyz' or not archive_owned(source):
        return False
    files = expected_root_files(source, root, url)
    if manifest['files'] != {name: digest(body) for name, body in files.items()}:
        return False
    return all(root_file_matches(root / name, body, ROOT_FILE_MODES[name]) for name, body in files.items())


def expected_root_files(source, root, url):
    executable = sys.executable
    interpreter = Path(os.path.abspath(executable))
    return {
        'config.json': config_content(service_url(url)),
        'bin/channels': wrapper_content(interpreter, root),
        'harness.pyz': source.read_bytes(),
    }


def root_file_matches(path, body, mode):
    canonical = canonical_path(path)
    details = canonical.stat()
    file_mode = details.st_mode
    if not stat.S_ISREG(file_mode):
        return False
    if stat.S_IMODE(file_mode) != mode:
        return False
    if details.st_size != len(body):
        return False
    return canonical.read_bytes() == body


def install(options, root, project, git_binding=None, program=None, filter_notice=''):
    url = installation_url(root, options.url)
    binding = native_binding(project, options.client)
    wrapper = canonical_path(root / 'bin/channels')
    manifest = manifest_data(root)
    record, existing = planned_record(options, root, project, manifest)
    documents, previous, created = prepare_binding(options, root, record, existing)
    wrapper_body, key, key_bytes = validated_root_artifacts(root, wrapper, options.key_file)
    resume = native_resume_command(options.client, project)
    guidance = next_step(options.client, filter_notice)
    result = {'action': options.action, 'root': str(root), 'binding': str(binding), 'command': record['command'],
              'name': record.get('name'), 'previous_bindings': previous, 'key': str(key),
              'resume_command': resume, 'next_step': guidance}
    register = registration_plan(root, record)
    if options.action == 'plan':
        print(json.dumps(result))
        return
    install_files(root, manifest, {'config.json': config_content(url), 'bin/channels': wrapper_body}, key_bytes)
    record_ownership(root, manifest, record)
    if register:
        register()
    if record['client'] == 'codex':
        prepare_codex_project(root, record, created)
    write_project_bindings(root, manifest, record, documents, created)
    if git_binding:
        write_filtered_binding(git_binding, program, wrapper, record)
    if not git_binding:
        atomic_write(binding, documents[binding])
    commit_created_ownership(root, manifest, record, created)
    if git_binding:
        git_binding.check_driver_config()
    print(json.dumps(result))


def planned_record(options, root, project, manifest):
    earlier = recorded_bindings(manifest, project, options.client)
    existing = next(iter(earlier), {})
    record = binding_record(root, project, options.client)
    name = planned_name(options.name, existing, root)
    if name is not None:
        record['name'] = name
    record['created'] = existing.get('created', [])
    return record, existing


def planned_name(requested, existing, root):
    if requested is KEEP_NAME and not existing:
        raise SetupError('Set NAME first for a new project or client. Supply --name instead of --keep-name.')
    if requested is not None and requested is not KEEP_NAME:
        return requested
    return saved_name(existing, root)


def saved_name(existing, root):
    """A malformed saved label would make every channel command at this root fail after installation."""
    if 'name' not in existing:
        return None
    recorded = existing['name']
    try:
        validate_member_label(recorded, 'name')
    except ValueError:
        raise SetupError(f'The name recorded for this project and client in {root / MANIFEST_FILE} is not valid. '
                         'Install again with a valid --name, uninstall this project and client, '
                         'or restore that file from a backup') from None
    return recorded


def installation_url(root, requested):
    config = canonical_path(root / 'config.json')
    url = service_url(requested)
    if not config.exists():
        return url
    saved_url = read_config(config)
    if saved_url is not None and saved_url != url:
        raise SetupError(f'This root uses {saved_url}. Install with --url {shlex.quote(saved_url)} '
                         'to add a project or client to the same service. Shared URL change for every project and '
                         f'client of this root: {address_command(root)}')
    return url


def prepare_binding(options, root, record, existing):
    binding = Path(record['path'])
    project = Path(record['project'])
    wrapper = root / 'bin/channels'
    if options.client == 'agy':
        return prepare_agy_binding(binding, wrapper, record, existing)
    if options.client == 'codex':
        body, created = codex_config(binding, wrapper)
        legacy_hooks_update(project, wrapper)
        return {binding: body}, [], created
    replaceable = ()
    if options.replace:
        replaceable = REPLACEABLE_WITH_FLAG
    body, previous, created = claude_settings(binding, record['command'], replaceable)
    return {binding: body}, previous, created


def validated_root_artifacts(root, wrapper, key_file):
    wrapper_body = checked_wrapper(root, wrapper)
    key = canonical_path(root / '.env/channel.key')
    key_bytes = installation_key(key, key_file)
    return wrapper_body, key, key_bytes


def prepare_agy_binding(binding, wrapper, record, existing):
    documents, created = agy_config.prepare_installation(binding, wrapper, record, existing)
    return documents, [], created


def checked_wrapper(root, wrapper):
    interpreter = Path(os.path.abspath(sys.executable))
    content = wrapper_content(interpreter, root)
    if wrapper.exists() and wrapper.read_bytes() != content and managed_wrapper_root(wrapper) is None:
        raise SetupError('Unrelated wrapper; preserving it')
    archive = canonical_path(root / 'harness.pyz')
    if archive.exists() and not archive_owned(archive):
        raise SetupError('Unrelated archive; preserving it')
    return content


def installation_key(key, source):
    if not source:
        return None
    supplied = protected_key(source)
    if key.exists() and protected_key(key).strip() != supplied.strip():
        raise SetupError('Existing shared key differs; preserving it')
    return supplied


def install_files(root, manifest, files, key_bytes):
    source = canonical_path(sys.argv[0])
    if source.suffix != '.pyz' or not archive_owned(source):
        raise SetupError('Install requires the downloaded zipapp')
    files = {'harness.pyz': source.read_bytes(), **files}
    key = root / '.env/channel.key'
    for directory in (root, root / 'bin', key.parent):
        canonical_path(directory).mkdir(parents=True, exist_ok=True, mode=0o700)
    key.parent.chmod(0o700)
    if key_bytes is not None and not key.exists():
        atomic_write(key, key_bytes, 0o600)
    for name, body in files.items():
        atomic_write(root / name, body, ROOT_FILE_MODES[name])
        manifest['files'][name] = digest(body)


def registration_plan(root, record):
    """Decide before writing files. Defer registration until the manifest records ownership."""
    if record['client'] != 'claude':
        return None
    project = Path(record['project'])
    wrapper = root / 'bin/channels'
    state = claude_tool_registration(project, wrapper)
    if state == 'foreign':
        raise SetupError('Another MCP server named channels is configured for this project; inspect it with claude mcp get channels')
    if state == 'absent':
        return partial(add_claude_tools, project, wrapper)
    return None


def prepare_codex_project(root, record, created):
    project = Path(record['project'])
    remove_legacy_codex_hook(project, root)
    binding = Path(record['path'])
    if not binding.parent.exists():
        created.append('directory')


def write_project_bindings(root, manifest, record, documents, created):
    binding = Path(record['path'])
    parent = binding.parent
    parent.mkdir(parents=True, exist_ok=True)
    if record['client'] == 'agy':
        install_agy_hooks(root, manifest, record, documents, created)


def install_agy_hooks(root, manifest, record, documents, created):
    """Checkpoint the first file before publishing the MCP binding so interrupted installs remain removable."""
    binding = Path(record['path'])
    hook_path = agy_config.hooks_path(binding)
    atomic_write(hook_path, documents[hook_path])
    checkpoint = agy_config.hook_checkpoint(record, created)
    record_ownership(root, manifest, checkpoint)
    agy_config.finalize_record(record)


def write_filtered_binding(git_binding, program, wrapper, record):
    binding = Path(record['path'])
    legacy_ownership = record['created']
    if git_binding.has_assignment():
        legacy_ownership = ()
    body = filtered_config(binding, wrapper, legacy_ownership)
    git_binding.enable(program, atomic_write)
    git_binding.cleanup_binding_temps()
    atomic_write(binding, body, prefix=git_binding.binding_prefix)
    git_binding.refresh()


def commit_created_ownership(root, manifest, record, created):
    existing = set(record['created'])
    record['created'] = sorted(existing.union(created))
    record_ownership(root, manifest, record)


def record_ownership(root, manifest, record):
    """Write the manifest with RECORD as the only binding record for its project and client."""
    hooks = manifest['hooks']
    matches = recorded_bindings(manifest, record['project'], record['client'])
    position = len(hooks)
    if matches:
        position = hooks.index(matches[0])
    # Updating the shared archive may leave every other binding unchanged.
    others = [item for item in hooks if (item['project'], item['client']) != (record['project'], record['client'])]
    others.insert(position, record)
    manifest['hooks'] = others
    write_manifest(root, manifest, 0o600)


def legacy_hooks_update(project, wrapper):
    """Return the legacy hooks document without this root's old callback, or None when it holds none.

    Installation and removal validate the document before any binding changes."""
    path = project / LEGACY_CODEX_HOOKS
    if not path.is_file():
        return None
    try:
        return legacy_hooks_without_callback(path, wrapper)
    except SetupError:
        raise
    except (ValueError, OSError, AttributeError, TypeError, KeyError):
        raise SetupError(f'{path} is not a hooks file this installer can read; fix or remove it') from None


def legacy_hooks_without_callback(path, wrapper):
    data = settings_document(path)
    before = json.dumps(data)
    remove_hook_event(data, 'Stop', shlex.join([str(wrapper), '--client', 'codex', 'hook']))
    if json.dumps(data) == before:
        return None
    if not data['hooks']['Stop']:
        del data['hooks']['Stop']
    if not data['hooks']:
        del data['hooks']
    return data


def remove_legacy_codex_hook(project, root):
    """Earlier releases waited in a Codex Stop hook; it would hold the turn open if it stayed."""
    data = legacy_hooks_update(project, root / 'bin/channels')
    if data is None:
        return False
    path = project / LEGACY_CODEX_HOOKS
    if data:
        atomic_write(path, json_bytes(data))
        return True
    # Nothing but that entry was in the file, so the file and what the old release left beside it go too.
    path.unlink()
    remove_legacy_lock_files(project, 'project')
    if not any(path.parent.iterdir()):
        path.parent.rmdir()
    return True


def claude_removal_plan(root, project, record, legacy):
    """Check everything before writing: return the new settings document and the external step."""
    path = project / NATIVE_BINDING_PATHS['claude']
    command = binding_command(root, 'claude')
    created = (record or {}).get('created', [])
    data = claude_settings_removed(path, command, created)
    if legacy and archive_owned(root / 'harness.pyz'):
        for entry in data.get('hooks', {}).get('Stop', []):
            entry['hooks'] = [item for item in entry['hooks'] if not legacy_callback(item, root)]
    def unregister():
        return unregister_claude_tools(project, root / 'bin/channels') if record else False
    changed = path.exists() and data != settings_document(path)
    body = json_bytes(data) if data or 'file' not in created else None
    return path, changed, body, created, unregister


def codex_removal_plan(root, project, record, legacy, git_binding=None):
    path = project / NATIVE_BINDING_PATHS['codex']
    created = (record or {}).get('created', [])
    if git_binding and git_binding.has_assignment():
        created = []
    elif git_binding and git_binding.tracked(git_binding.name):
        created = [item for item in created if item not in ('file', 'directory')]
    wrapper = root / 'bin/channels'
    legacy_hooks_update(project, wrapper)
    content = codex_config_removed(path, wrapper, created) if path.exists() else ''
    changed = path.exists() and content.encode() != path.read_bytes()
    body = content.encode() if content or 'file' not in created else None
    def remove_legacy():
        return remove_legacy_codex_hook(project, root)
    return path, changed, body, created, remove_legacy


def agy_removal_plan(root, project, record, legacy):
    path = native_binding(project, 'agy')
    external = no_change
    plan = None
    for target, changed, body, created in agy_config.removal_decisions(path, record):
        plan = (target, changed, body, created, external)
        external = partial(apply_removal, plan, atomic_write)
    return plan


def no_change():
    return False


REMOVAL_PLANS = {'claude': claude_removal_plan, 'codex': codex_removal_plan, 'agy': agy_removal_plan}


def apply_removal(plan, write):
    """Write one planned removal and delete only the file and directory this install created."""
    path, changed, body, created, external = plan
    external_changed = external()
    if not changed:
        return external_changed
    if body is None:
        path.unlink()
    if body is not None:
        write(path, body)
    if 'directory' in created and not any(path.parent.iterdir()):
        path.parent.rmdir()
    return True


def uninstall(options, root, project, clients, git_binding=None):
    manifest = manifest_data(root)
    removed = []
    legacy = not (root / MANIFEST_FILE).exists()
    remaining = [item for item in manifest['hooks']
                 if (item['project'], item['client']) not in {(str(project), client) for client in clients}]
    if options.purge_key and remaining:
        raise SetupError('Cannot purge shared key: another registered project or adapter still depends on this root')
    refuse_busy_session_locks(root)
    plans = removal_plans(root, project, clients, manifest, git_binding, legacy)
    bindings_removed = remove_bindings(plans, git_binding)
    manifest['hooks'] = remaining
    kept = []
    if remaining:
        write_manifest(root, manifest)
    if not remaining and not legacy:
        remove_installation_files(root, manifest['files'], removed)
    remove_legacy_lock_files(project, 'project')
    follow_up = remove_installation_key(options, root, project, removed)
    # Pruning comes last: this process holds the root until it finishes and changes nothing afterwards.
    prune_empty_directories(root)
    if legacy and root.exists():
        kept.append(str(root) + ' (legacy ownership across projects unknown; shared files preserved)')
    unconfirmed = unconfirmed_work(root)
    print(json.dumps({'action': 'uninstall', 'bindings_removed': bindings_removed,
                      'removed': removed, 'kept': kept + remaining_paths(root), 'purge_key_command': follow_up,
                      'unconfirmed': unconfirmed,
                      'discard_unconfirmed_command': discard_command(root, unconfirmed) if not manifest['hooks'] else None,
                      'note': UNINSTALL_NOTICE}))


def removal_plans(root, project, clients, manifest, git_binding, legacy):
    """Validate every client before changing any of its files."""
    plans = []
    for client in clients:
        records = recorded_bindings(manifest, project, client)
        record = next(iter(records), None)
        if client == 'agy' and not record:
            continue
        if client == 'codex' and git_binding:
            plan = codex_removal_plan(root, project, record, legacy, git_binding)
            plans.append((client, plan))
            continue
        plan = REMOVAL_PLANS[client](root, project, record, legacy)
        plans.append((client, plan))
    return plans


def remove_bindings(plans, git_binding):
    removed = []
    for client, plan in plans:
        if remove_binding(client, plan, git_binding):
            removed.append({'client': client, 'path': str(plan[0])})
    return removed


def remove_binding(client, plan, binding):
    if client != 'codex' or not binding:
        return apply_removal(plan, atomic_write)
    write = atomic_write
    if binding.has_assignment():
        write = binding.metadata_writer(atomic_write)
    changed = apply_removal(plan, write)
    return binding.disable(atomic_write) or changed


def remove_installation_files(root, files, removed):
    for name, expected in files.items():
        if name not in ('harness.pyz', 'config.json', 'bin/channels'):
            raise SetupError('Unknown manifest file; preserving it')
        path = canonical_path(root / name)
        if path.exists() and digest(path.read_bytes()) == expected:
            path.unlink()
            removed.append(str(path))
    (root / MANIFEST_FILE).unlink(missing_ok=True)
    remove_generated_state(root, removed)
    remove_legacy_lock_files(root, 'root')


def remove_installation_key(options, root, project, removed):
    key = canonical_path(root / '.env/channel.key')
    if options.purge_key and key.exists():
        key.unlink()
        removed.append(str(key))
    if options.purge_key:
        purge_joined_topics(root, removed)
    follow_up = None
    if key.exists() or (root / 'joined-topics.json').exists():
        installer = Path(sys.argv[0]).absolute()
        follow_up = purge_fallback_command(root, key)
        if installer.is_file():
            follow_up = shlex.join(['python3', str(installer), 'uninstall',
                                   '--target', str(root), '--project', str(project), '--purge-key'])
    return follow_up


def purge_fallback_command(root, key):
    remove_files = shlex.join(['rm', '-f', '--', str(key), str(root / 'joined-topics.json'),
                               str(root / 'joined-topics.lock')])
    return f'{remove_files} && {remove_if_empty_command(key.parent)} && {remove_if_empty_command(root)}'


def purge_joined_topics(root, removed):
    paths = [root / name for name in ('joined-topics.json', 'joined-topics.lock')]
    for path in [path for path in paths if path.exists()]:
        path.unlink()
        removed.append(str(path))


def report_nothing_installed(root, project):
    print(json.dumps({'action': 'uninstall', 'bindings_removed': [], 'removed': [], 'kept': [], 'purge_key_command': None,
                      'note': 'Nothing is installed at ' + str(root) + ' for ' + str(project)}))


def clean_removed_root(root):
    if (root / 'config.json').exists() or (root / MANIFEST_FILE).exists():
        return
    remove_generated_state(root, [])
    prune_empty_directories(root)


def finish_removal_waiting(root):
    """Wait for an active uninstall or command to release the root lock, then clear any removed root residue."""
    try:
        with directory_lock(canonical_path(root), fcntl.LOCK_EX):
            clean_removed_root(root)
    except (SetupError, OSError):
        return


def legacy_callback(hook, root):
    binding = managed_binding(hook.get('command', ''))
    return hook.get('type') == 'command' and binding is not None and binding[:2] == (str(root), '--profile')
