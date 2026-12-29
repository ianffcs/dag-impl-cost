# Native launch capability owner: one POSIX sh module shared by the launcher
# (bin/impl-dag), the GraalVM tracing agent driver (scripts/native/ImplDagNative.java
# consumes the same contract file), the native build (scripts/build-native.sh),
# and Skill artifact packaging (scripts/package-skill.sh).
#
# It owns exactly three things, so the contract in
# scripts/native/impl-dag.capabilities has one meaning everywhere:
#   1. Platform declarations        -- capabilities_platform_declared
#   2. SHA-256 content hashing      -- capabilities_sha256
#   3. Trace prefix eligibility and artifact identity verification
#                                   -- capabilities_native_eligible,
#                                      capabilities_verify_identity
#
# Trace record semantics (also documented in the contract header): field 2 is
# the prefix depth used ONLY for launcher eligibility (1 = first argv word,
# 2 = first two words); field 3 is the complete argv template executed by the
# Java tracer, which never applies prefix depth as an execution gate.
#
# Sourced, not executed. Consumers keep POSIX sh.

# capabilities_platform_declared <contract> <platform>
# Succeeds when the contract declares a native artifact for <platform>.
capabilities_platform_declared() {
    [ -f "$1" ] || return 1
    awk -F '\t' -v platform="$2" \
        '$1 == "platform" && $2 == platform { found = 1 } END { exit !found }' "$1"
}

# capabilities_sha256 <file>
# Print the SHA-256 hex digest of <file>. Returns 0 on success; returns 3
# (fail-closed, no output) when neither sha256sum nor shasum is on PATH.
capabilities_sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    else
        return 3
    fi
}

# capabilities_native_eligible <contract> <argv word 1> <argv word 2>
# Succeeds when a trace record covers the argv prefix: depth 1 matches the
# first word only; depth 2 matches the first two words. This decides native
# launch eligibility only; the Java tracer executes complete argv templates.
capabilities_native_eligible() {
    [ -f "$1" ] || return 1
    awk -F '\t' -v c1="${2:-}" -v c2="${3:-}" '
        $1 == "trace" {
            split($3, command, "\\|")
            depth = $2 + 0
            if (command[1] == c1 && (depth == 1 || (depth >= 2 && command[2] == c2))) {
                found = 1
            }
        }
        END { exit !found }
    ' "$1"
}

# capabilities_verify_identity <identity> <platform> <contract> [jar [binary]]
# Verify a recorded native artifact identity file against live content:
# artifact name, platform membership, and the contract hash. Every recorded
# hash must be exactly 64 lowercase hexadecimal characters. When a live JAR
# or binary path is supplied, the identity must record a well-formed hash for
# it and the live file must hash to the recorded value; a missing, malformed,
# or mismatched recorded hash fails verification. Returns 0 when verified;
# returns 1 with a human-readable $capabilities_identity_reason when a
# recorded fact is stale, mismatched, or unverifiable; returns 3 when no
# SHA-256 tool is on PATH.
capabilities_verify_identity() {
    identity_file=$1
    platform_name=$2
    contract_file=$3
    jar_file=${4:-}
    binary_file=${5:-}
    capabilities_identity_reason=
    [ -f "$identity_file" ] || {
        capabilities_identity_reason="identity file $identity_file is missing"
        return 1
    }
    current_contract=$(capabilities_sha256 "$contract_file") || {
        capabilities_identity_reason="no SHA-256 tool (sha256sum or shasum) on PATH"
        return 3
    }
    current_jar=
    if [ -n "$jar_file" ]; then
        [ -f "$jar_file" ] || {
            capabilities_identity_reason="JAR $jar_file is missing; identity is unverifiable"
            return 1
        }
        current_jar=$(capabilities_sha256 "$jar_file") || {
            capabilities_identity_reason="no SHA-256 tool (sha256sum or shasum) on PATH"
            return 3
        }
    fi
    current_binary=
    if [ -n "$binary_file" ]; then
        [ -f "$binary_file" ] || {
            capabilities_identity_reason="native binary $binary_file is missing"
            return 1
        }
        current_binary=$(capabilities_sha256 "$binary_file") || {
            capabilities_identity_reason="no SHA-256 tool (sha256sum or shasum) on PATH"
            return 3
        }
    fi
    if reason=$(awk -F '\t' -v p="$platform_name" -v cc="$current_contract" \
        -v cj="$current_jar" -v cb="$current_binary" '
        function hex64(value) { return length(value) == 64 && value ~ /^[0-9a-f]+$/ }
        $1 == "artifact" { artifact = $2 }
        $1 == "platform" && $2 == p { platform = 1 }
        $1 == "contract-sha256" { contract = $2 }
        $1 == "jar-sha256" { jar = $2 }
        $1 == "binary-sha256" { binary = $2 }
        END {
            if (artifact != "impl-dag-opt-cost") {
                print "artifact name is " (artifact == "" ? "missing" : artifact) \
                    ", expected impl-dag-opt-cost"
                exit 1
            }
            if (!platform) {
                print "platform " p " is not recorded in the identity"
                exit 1
            }
            if (contract == "") {
                print "identity does not record contract-sha256"
                exit 1
            }
            if (!hex64(contract)) {
                print "recorded contract-sha256 is malformed (want 64 hexadecimal characters)"
                exit 1
            }
            if (contract != cc) {
                print "capabilities contract hash mismatch"
                exit 1
            }
            if (jar != "" && !hex64(jar)) {
                print "recorded jar-sha256 is malformed (want 64 hexadecimal characters)"
                exit 1
            }
            if (cj != "") {
                if (jar == "") {
                    print "identity does not record jar-sha256; JAR freshness is unverifiable"
                    exit 1
                }
                if (jar != cj) {
                    print "JAR hash does not match recorded jar-sha256 (stale JAR)"
                    exit 1
                }
            }
            if (binary != "" && !hex64(binary)) {
                print "recorded binary-sha256 is malformed (want 64 hexadecimal characters)"
                exit 1
            }
            if (cb != "") {
                if (binary == "") {
                    print "identity does not record binary-sha256; native binary freshness is unverifiable"
                    exit 1
                }
                if (binary != cb) {
                    print "native binary hash does not match recorded binary-sha256"
                    exit 1
                }
            }
        }' "$identity_file"); then
        return 0
    fi
    capabilities_identity_reason=${reason:-identity verification failed}
    return 1
}
