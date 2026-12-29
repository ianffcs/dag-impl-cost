#!/bin/sh
set -eu

root=$(CDPATH= cd -P -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
. "$root/scripts/native/capabilities.sh"
jar=target/impl-dag.jar
if [ ! -f "$jar" ]; then
    printf '%s\n' 'Build the JAR with mise run build-jar first.' >&2
    exit 1
fi

case "${1:-}" in
    '') variant=portable ;;
    --native)
        variant=$(bin/impl-dag --launcher-platform)
        if ! capabilities_platform_declared scripts/native/impl-dag.capabilities "$variant"; then
            printf '%s\n' "Native artifacts are not declared for $variant." >&2
            exit 1
        fi
        if [ "$variant" = unsupported ] || [ ! -x target/impl-dag ] ||
           [ ! -f target/impl-dag.platform ] ||
           [ "$(cat target/impl-dag.platform)" != "$variant" ] ||
           [ ! -f target/impl-dag.identity ] || [ ! target/impl-dag -nt "$jar" ]; then
            printf '%s\n' 'Build the native executable on this host with mise run build-native first.' >&2
            exit 1
        fi
        if ! capabilities_verify_identity target/impl-dag.identity "$variant" \
            scripts/native/impl-dag.capabilities "$jar" target/impl-dag; then
            printf '%s\n' "Native artifact identity is stale (${capabilities_identity_reason:-unknown}); rebuild with mise run build-native." >&2
            exit 1
        fi
        ;;
    *) printf '%s\n' 'Usage: package-skill.sh [--native]' >&2; exit 2 ;;
esac

stage=$(mktemp -d "$root/target/skill-package.XXXXXX")
trap 'rm -rf "$stage"' EXIT
skill="$stage/impl-dag-opt-cost"
mkdir -p "$skill/bin" "$skill/lib"
cp SKILL.md WORKFLOW.md pricing.json dag-template.html .env.example "$skill/"
cp bin/impl-dag "$skill/bin/impl-dag"
cp scripts/native/capabilities.sh "$skill/lib/capabilities.sh"
cp scripts/native/impl-dag.capabilities "$skill/lib/impl-dag.capabilities"
cp scripts/install-skill.sh "$skill/install.sh"
cp -p "$jar" "$skill/lib/impl-dag.jar"
chmod +x "$skill/bin/impl-dag" "$skill/install.sh"

# Public release docs and the standalone example. Copy release docs when
# present so packaging works on a partially populated checkout; the release
# gate (verify-release.sh) enforces that a release archive is complete.
# Only named public docs are staged, never whole private/internal directories.
for doc in README.md LICENSE CONTRIBUTING.md SECURITY.md CHANGELOG.md; do
    if [ -f "$doc" ]; then
        cp "$doc" "$skill/$doc"
    fi
done
mkdir -p "$skill/docs"
for doc in worker-protocol.md omh.md architecture.md releasing.md; do
    if [ -f "docs/$doc" ]; then
        cp "docs/$doc" "$skill/docs/$doc"
    fi
done
if [ -d examples/standalone ]; then
    mkdir -p "$skill/examples"
    cp -Rp examples/standalone "$skill/examples/standalone"
    find "$skill/examples" -type d -name __pycache__ -prune -exec rm -rf {} +
    find "$skill/examples" -type f -name '*.pyc' -delete
fi
for doc in subskills/*/SKILL.md; do
    if [ -f "$doc" ]; then
        mkdir -p "$skill/$(dirname "$doc")"
        cp "$doc" "$skill/$doc"
    fi
done

if [ "$variant" != portable ]; then
    native="$skill/lib/native/$variant"
    mkdir -p "$native"
    cp -p target/impl-dag "$native/"
    cp -p target/impl-dag.identity "$native/impl-dag.identity"
    for library in target/libmanagement_ext.so target/libmanagement_ext.dylib; do
        if [ -f "$library" ]; then cp -p "$library" "$native/"; fi
    done
fi

archive="target/impl-dag-opt-cost-$variant.tar.gz"
if tar --version 2>/dev/null | grep -q 'GNU tar'; then
    tar --sort=name --owner=0 --group=0 --numeric-owner \
        --mtime="@${SOURCE_DATE_EPOCH:-0}" \
        -C "$stage" -czf "$stage/skill.tar.gz" impl-dag-opt-cost
else
    tar --owner=0 --group=0 --numeric-owner \
        -C "$stage" -czf "$stage/skill.tar.gz" impl-dag-opt-cost
fi
mv "$stage/skill.tar.gz" "$archive"
printf '%s\n' "$root/$archive"
