#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -P -- "$(dirname -- "$0")" && pwd)
. "$script_dir/native/capabilities.sh"

if [ -n "${GRAALVM_HOME:-}" ]; then
    graal_java="$GRAALVM_HOME/bin/java"
    graal_javac="$GRAALVM_HOME/bin/javac"
    native_image="$GRAALVM_HOME/bin/native-image"
else
    graal_java=java
    graal_javac=javac
    native_image=native-image
fi
if ! command -v "$native_image" >/dev/null 2>&1; then
    printf '%s\n' 'Native Image is unavailable. Use GraalVM or set GRAALVM_HOME.' >&2
    exit 1
fi

jar=target/impl-dag.jar
if [ ! -f "$jar" ]; then
    printf '%s\n' 'Build target/impl-dag.jar first with mise run build-jar.' >&2
    exit 1
fi
platform=$(bin/impl-dag --launcher-platform)
if ! capabilities_platform_declared scripts/native/impl-dag.capabilities "$platform"; then
    printf '%s\n' "Native artifacts are not declared for $platform." >&2
    exit 1
fi
metadata=$(mktemp -d "$PWD/target/native-metadata.XXXXXX")
trap 'rm -rf "$metadata"' EXIT
jar_hash_before=$(capabilities_sha256 "$jar") || {
    printf '%s\n' 'Native build requires sha256sum or shasum on PATH.' >&2
    exit 1
}
classes="$metadata/classes"
"$graal_javac" --add-modules org.graalvm.nativeimage -cp "$jar" \
    -d "$classes" scripts/native/ImplDagNative.java

# Load every lazily resolved handler on the JVM to capture the AOT classes
# and reflection used by namespace initialization.
"$graal_java" --add-modules org.graalvm.nativeimage \
    "-agentlib:native-image-agent=config-output-dir=$metadata" \
    -cp "$jar:$classes" buildsupport.ImplDagNative "$metadata" \
    scripts/native/impl-dag.capabilities >/dev/null

"$native_image" --no-fallback -O1 --parallelism=2 -J-Xmx4g \
    -march=compatibility --features=buildsupport.ImplDagNative \
    '--initialize-at-build-time=clojure,impl_dag,observability,malli,borkdude,hiccup,charm,hiccup2,datascript,extend_clj,me.tonsky,ragtime,resauce' \
    '--initialize-at-build-time=org.jline.utils.InfoCmp$Capability' \
    -H:+UnlockExperimentalVMOptions "-H:ConfigurationFileDirectories=$metadata" \
    -H:-UnlockExperimentalVMOptions \
    -cp "$jar:$classes" impl_dag.cli -o target/impl-dag
printf '%s\n' "$platform" > target/impl-dag.platform
binary_hash=$(capabilities_sha256 target/impl-dag) || {
    printf '%s\n' 'Native build requires sha256sum or shasum on PATH.' >&2
    exit 1
}
contract_hash=$(capabilities_sha256 scripts/native/impl-dag.capabilities) || {
    printf '%s\n' 'Native build requires sha256sum or shasum on PATH.' >&2
    exit 1
}
jar_hash_after=$(capabilities_sha256 "$jar") || {
    printf '%s\n' 'Native build requires sha256sum or shasum on PATH.' >&2
    exit 1
}
if [ "$jar_hash_before" != "$jar_hash_after" ]; then
    printf '%s\n' 'JAR changed during native build; rebuild the native artifact.' >&2
    exit 1
fi
{
    printf 'artifact\timpl-dag-opt-cost\nplatform\t%s\njar-sha256\t%s\nbinary-sha256\t%s\ncontract-sha256\t%s\n' \
        "$platform" "$jar_hash_after" "$binary_hash" "$contract_hash"
} > target/impl-dag.identity
if ! capabilities_verify_identity target/impl-dag.identity "$platform" \
    scripts/native/impl-dag.capabilities "$jar" target/impl-dag; then
    printf '%s\n' "Native artifact self-check failed: ${capabilities_identity_reason:-unknown}." >&2
    exit 1
fi
