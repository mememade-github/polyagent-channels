#!/bin/bash
# Run Codex evaluation in a fresh context outside the repository.
# Reports must be strictly outside every Git repository or untracked and
# gitignored under <project-root>/wip/, outside any Git metadata directory or
# nested Git repository, with no symlinks or .git components.
# Any stale regular file at the destination is unlinked (preserving hardlink
# siblings) before execution; Codex writes inside its isolated directory and
# the helper publishes the result atomically.
set -euo pipefail

export LC_ALL=C
for var in "${!GIT_@}"; do
    unset "$var"
done

ROLE="${1:-}"
PROJECT_ROOT="${2:-}"
PROMPT_FILE="${3:-}"
RAW_OUTPUT_FILE="${4:-}"
CODEX_BIN="${CODEX_BIN:-codex}"

die_usage() {
    echo "$1" >&2
    exit 2
}

CAPTURED_OUT=""
CAPTURED_RC=0
CAPTURED_ERR=""

capture_cmd() {
    local raw="" meta=""
    raw=$(
        exec 3>&1
        local err="" rc=0 first_err=""
        err=$("$@" 2>&1 1>&3) || rc=$?
        first_err="${err%%$'\n'*}"
        first_err=$(printf '%s' "$first_err" | LC_ALL=C tr '[:cntrl:]' ' ' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//')
        printf '\n%d:%s' "$rc" "$first_err" >&3
    )
    meta="${raw##*$'\n'}"
    CAPTURED_OUT="${raw%"$meta"}"
    CAPTURED_OUT="${CAPTURED_OUT%$'\n'}"
    CAPTURED_OUT="${CAPTURED_OUT%$'\n'}"
    CAPTURED_RC="${meta%%:*}"
    CAPTURED_ERR="${meta#*:}"
}

case "$ROLE" in
    evaluate) ;;
    *)
        die_usage "Usage: $0 evaluate <project-root> <prompt-file> <output-file>"
        ;;
esac

reject_control_chars() {
    local label="$1"
    local value="$2"
    case "$value" in
        *[[:cntrl:]]*)
            die_usage "ERROR: $label must not contain control characters."
            ;;
    esac
}

[ -n "$PROJECT_ROOT" ] ||
    die_usage "ERROR: evaluate requires a project-root."
reject_control_chars "project root" "$PROJECT_ROOT"
capture_cmd git -C "$PROJECT_ROOT" rev-parse --is-inside-work-tree
if [ "$CAPTURED_RC" -ne 0 ]; then
    case "$CAPTURED_ERR" in
        "fatal: not a git repository (or any "*)
            die_usage "ERROR: not a git repository: $PROJECT_ROOT"
            ;;
        *)
            die_usage "ERROR: git failed for project root ($PROJECT_ROOT): ${CAPTURED_ERR:-exit $CAPTURED_RC}"
            ;;
    esac
fi
[ "$CAPTURED_OUT" = "true" ] ||
    die_usage "ERROR: project root is not inside a git work tree: $PROJECT_ROOT"

PROJECT_ROOT=$(git -C "$PROJECT_ROOT" rev-parse --show-toplevel)
PROJECT_ROOT=$(realpath -- "$PROJECT_ROOT")
PROJECT_GIT_DIR=$(git -C "$PROJECT_ROOT" rev-parse --absolute-git-dir)
PROJECT_GIT_DIR=$(realpath -- "$PROJECT_GIT_DIR")

[ -f "$PROMPT_FILE" ] && [ -r "$PROMPT_FILE" ] ||
    die_usage "ERROR: prompt file missing or unreadable: $PROMPT_FILE"

[ -n "$RAW_OUTPUT_FILE" ] ||
    die_usage "ERROR: evaluate requires an output-file."

reject_symlinks_and_git_components() {
    local path="$1"
    local prefix=""
    local rest="${path#/}"
    local part=""

    while [ -n "$rest" ]; do
        part="${rest%%/*}"
        if [ "$rest" = "$part" ]; then
            rest=""
        else
            rest="${rest#*/}"
        fi
        [ -n "$part" ] || continue
        if [ "$part" = ".git" ]; then
            die_usage "ERROR: output path must not contain a .git component: $path"
        fi
        prefix="${prefix}/${part}"
        if [ -L "$prefix" ]; then
            die_usage "ERROR: output path must not contain symlinks ($prefix): $path"
        fi
    done
}

reject_nested_git_repo() {
    local walk="$1"
    local allowed_git_dir="$2"
    local target="$3"
    local label="${4:-output path}"
    local parent=""
    local is_wt=""
    local is_gitdir=""
    local git_dir_out=""
    local resolved_git_dir=""

    while :; do
        if [ -n "$allowed_git_dir" ] && [ "$walk" = "$PROJECT_ROOT" ]; then
            break
        fi
        if [ -e "$walk/.git" ] || [ -L "$walk/.git" ]; then
            die_usage "ERROR: $label is inside a git repository ($walk): $target"
        fi
        if [ -d "$walk" ]; then
            capture_cmd git -C "$walk" rev-parse --is-inside-work-tree --is-inside-git-dir --absolute-git-dir
            if [ "$CAPTURED_RC" -eq 0 ]; then
                {
                    IFS= read -r is_wt || true
                    IFS= read -r is_gitdir || true
                    IFS= read -r git_dir_out || true
                } <<<"$CAPTURED_OUT"
                resolved_git_dir=$(realpath -- "$git_dir_out")
                if [ -z "$allowed_git_dir" ]; then
                    die_usage "ERROR: $label is inside a git repository ($walk -> $resolved_git_dir): $target"
                elif [ "$is_wt" != "true" ] || [ "$is_gitdir" != "false" ] || [ "$resolved_git_dir" != "$allowed_git_dir" ]; then
                    die_usage "ERROR: $label is inside a git metadata or nested repository ($walk -> $resolved_git_dir): $target"
                fi
            elif [ -n "$allowed_git_dir" ]; then
                die_usage "ERROR: cannot verify git boundary at $walk for $target: ${CAPTURED_ERR:-exit $CAPTURED_RC}"
            else
                case "$CAPTURED_ERR" in
                    "fatal: not a git repository (or any "*) ;;
                    *)
                        die_usage "ERROR: cannot verify git boundary at $walk for $target: ${CAPTURED_ERR:-exit $CAPTURED_RC}"
                        ;;
                esac
            fi
        fi
        parent="$(dirname -- "$walk")"
        [ "$parent" != "$walk" ] || break
        walk="$parent"
    done
}

# validate_output_path <path>: enforce closed output domain and set OUTPUT_FILE.
validate_output_path() {
    local raw="$1"
    local candidate=""
    local norm=""
    local base=""
    local rel=""

    [ -n "$raw" ] ||
        die_usage "ERROR: evaluate requires an output-file."

    reject_control_chars "output path" "$raw"

    case "$raw" in
        */)
            die_usage "ERROR: output path must not be a directory: $raw"
            ;;
        /*) candidate="$raw" ;;
        *)
            reject_control_chars "working directory" "$PWD"
            candidate="$PWD/$raw"
            ;;
    esac

    base="$(basename -- "$candidate")"
    if [ "$base" = "." ] || [ "$base" = ".." ] || [ "$base" = "/" ]; then
        die_usage "ERROR: output path must name a file: $raw"
    fi

    reject_symlinks_and_git_components "$candidate"

    norm=$(realpath -s -m -- "$candidate")
    reject_symlinks_and_git_components "$norm"

    if [ -d "$norm" ]; then
        die_usage "ERROR: output path must not be a directory: $norm"
    fi
    if [ -e "$norm" ] && [ ! -f "$norm" ]; then
        die_usage "ERROR: output path must be a regular file: $norm"
    fi

    case "$norm" in
        "$PROJECT_GIT_DIR"|"$PROJECT_GIT_DIR"/*)
            die_usage "ERROR: output path is inside the project git directory ($PROJECT_GIT_DIR): $norm"
            ;;
        "$PROJECT_ROOT"/wip/*)
            reject_nested_git_repo "$(dirname -- "$norm")" "$PROJECT_GIT_DIR" "$norm"
            rel="${norm#"$PROJECT_ROOT/"}"
            capture_cmd git --literal-pathspecs -C "$PROJECT_ROOT" ls-files --error-unmatch -- "$rel"
            case "$CAPTURED_RC" in
                0)
                    die_usage "ERROR: output path is tracked in git: $norm"
                    ;;
                1) ;;
                *)
                    die_usage "ERROR: git ls-files failed (exit $CAPTURED_RC) for $norm: ${CAPTURED_ERR:-unknown error}"
                    ;;
            esac
            # --no-index checks .gitignore literally (check-ignore rejects
            # --literal-pathspecs); tracked files are already rejected above.
            capture_cmd git -C "$PROJECT_ROOT" check-ignore -q --no-index -- "$rel"
            case "$CAPTURED_RC" in
                0) ;;
                1)
                    die_usage "ERROR: output path under wip/ must be gitignored: $norm"
                    ;;
                *)
                    die_usage "ERROR: git check-ignore failed (exit $CAPTURED_RC) for $norm: ${CAPTURED_ERR:-unknown error}"
                    ;;
            esac
            ;;
        "$PROJECT_ROOT"|"$PROJECT_ROOT"/*)
            die_usage "ERROR: in-repo output must be under wip/ and gitignored: $norm"
            ;;
        *)
            reject_nested_git_repo "$(dirname -- "$norm")" "" "$norm"
            ;;
    esac

    OUTPUT_FILE="$norm"
}

OUTPUT_FILE=""
ISOLATED_ROOT=""
TMP_OUTPUT=""
cleanup() {
    [ -z "$TMP_OUTPUT" ] || rm -f -- "$TMP_OUTPUT"
    [ -z "$ISOLATED_ROOT" ] || rm -rf "$ISOLATED_ROOT"
}
trap cleanup EXIT

validate_output_path "$RAW_OUTPUT_FILE"
PROMPT_REAL=$(realpath -- "$PROMPT_FILE")
[ "$PROMPT_REAL" != "$OUTPUT_FILE" ] && [ ! "$PROMPT_FILE" -ef "$OUTPUT_FILE" ] ||
    die_usage "ERROR: output path must not be the same file as prompt file: $OUTPUT_FILE"

# Outside every Git repository: no recursive AGENTS.md auto-load.
ISOLATED_ROOT=$(mktemp -d)
ISOLATED_ROOT=$(realpath -- "$ISOLATED_ROOT")
reject_control_chars "isolated working directory" "$ISOLATED_ROOT"
reject_nested_git_repo "$ISOLATED_ROOT" "" "$ISOLATED_ROOT" "isolated working directory"
WORK_OUTPUT="$ISOLATED_ROOT/report.md"

OUTPUT_DIR="$(dirname -- "$OUTPUT_FILE")"
mkdir -p -- "$OUTPUT_DIR"
validate_output_path "$RAW_OUTPUT_FILE"
[ -w "$OUTPUT_DIR" ] ||
    { echo "ERROR: output directory is not writable: $OUTPUT_DIR" >&2; exit 1; }
rm -f -- "$OUTPUT_FILE"

ARGS=(
    exec
    --ephemeral
    --ignore-user-config
    --disable hooks
    -C "$ISOLATED_ROOT"
    --skip-git-repo-check
)

if [ -f /.dockerenv ]; then
    # Compatibility measure: under Docker's default seccomp profile bubblewrap
    # cannot create namespaces, so inside a container the evaluator runs
    # unsandboxed with the container's access. /.dockerenv marks any Docker
    # container; one that would allow bubblewrap is bypassed as well.
    ARGS+=(--dangerously-bypass-approvals-and-sandbox)
else
    ARGS+=(--sandbox workspace-write)
fi

if { cat < "$PROMPT_FILE" &&
     printf '\nWrite the evaluation report to %s. This path overrides any other report path given above.\n' "$WORK_OUTPUT"; } |
    "$CODEX_BIN" "${ARGS[@]}" - >/dev/null; then
    :
else
    STATUS=$?
    echo "ERROR: evaluator process failed (exit $STATUS)." >&2
    exit "$STATUS"
fi

[ ! -L "$WORK_OUTPUT" ] && [ -f "$WORK_OUTPUT" ] && [ -s "$WORK_OUTPUT" ] ||
    { echo "ERROR: evaluator did not write a non-empty regular report: $WORK_OUTPUT" >&2; exit 1; }

validate_output_path "$RAW_OUTPUT_FILE"

TMP_OUTPUT=$(mktemp "$OUTPUT_DIR/.eval-report.XXXXXX")
cp -- "$WORK_OUTPUT" "$TMP_OUTPUT"
chmod 0644 "$TMP_OUTPUT"
mv -f -- "$TMP_OUTPUT" "$OUTPUT_FILE"
TMP_OUTPUT=""

cat -- "$OUTPUT_FILE"
