#!/bin/sh
set -eu

root=$(CDPATH= cd -P -- "$(dirname -- "$0")/.." && pwd)
if [ "$#" -ne 1 ]; then
    printf '%s\n' 'Usage: export-public.sh EMPTY_DESTINATION' >&2
    exit 2
fi
destination=$1
if [ -e "$destination" ] && [ -n "$(ls -A "$destination" 2>/dev/null)" ]; then
    printf '%s\n' "export-public: destination must be empty: $destination" >&2
    exit 1
fi

cd "$root"
mkdir -p "$destination/docs/security" "$destination/examples" \
         "$destination/scripts" "$destination/.codex"

for file in README.md LICENSE CONTRIBUTING.md SECURITY.md CHANGELOG.md \
            SKILL.md WORKFLOW.md .gitignore .env.example .env.observability.example \
            deps.edn deps-lock.edn build.clj mise.toml compose.yaml \
            dag-template.html pricing.json .mcp.json; do
    cp -p "$file" "$destination/$file"
done
cp -p .codex/config.toml "$destination/.codex/config.toml"

cp -Rp src resources test test-integration bin subskills "$destination/"
cp -Rp examples/standalone "$destination/examples/standalone"
cp -Rp scripts/native "$destination/scripts/native"
for script in audit-pull.sh build-native.sh deps_lock.clj export-public.sh \
              impl-dag.sh install-skill.sh judgment-cascade-adapter.bb \
              judgment-mcp-adapter.bb obs08_scenario.clj package-skill.sh \
              repl.sh repl_eval.clj repl_serve.clj verify-release.sh; do
    cp -p "scripts/$script" "$destination/scripts/$script"
done

for doc in worker-protocol.md omh.md architecture.md releasing.md \
           observability.md pricing-authority.md; do
    cp -p "docs/$doc" "$destination/docs/$doc"
done
cp -p docs/security/audit-copy.md docs/security/approval-authority.md \
      "$destination/docs/security/"

printf '%s\n' "$destination"
