#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#
# doctor.sh - Diagnostic tool for Agentic Migrations prerequisites and environment readiness
#
set -u

# Default flag values
JAVA_PATH_ARG=""
VALIDATION_CLI_PATH_ARG=""
DBX_DUMP_PATH_ARG=""
WORKSPACE_DIR_ARG=""
DATABRICKS_PROFILE_ARG=""
TABLEMAP_PATH_ARG=""

CHECK_NAMES=()
CHECK_STATUSES=()
CHECK_DETAILS=()
CHECK_REMEDIATIONS=()

# Redacts credential patterns (client_secret, token, password, OAuth/PAT tokens,
# Bearer headers, and URL userinfo secrets) from diagnostic messages while
# keeping variable names, `user: token`, and `passwordSecret` paths intact.
redact_diagnostic_secrets() {
  local text="$1"
  if [[ -z "$text" ]]; then
    return
  fi

  local secret_suffix="([Cc][Ll][Ii][Ee][Nn][Tt][_-]?[Ss][Ee][Cc][Rr][Ee][Tt]|[Oo][Aa][Uu][Tt][Hh]2?[_-]?[Ss][Ee][Cc][Rr][Ee][Tt]|[Aa][Pp][Ii][_-]?[Kk][Ee][Yy]|[Pp][Rr][Ii][Vv][Aa][Tt][Ee][_-]?[Kk][Ee][Yy]|[Pp][Aa][Ss][Ss][Pp][Hh][Rr][Aa][Ss][Ee]|[Tt][Oo][Kk][Ee][Nn]|[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd]|[Pp][Aa][Ss][Ss][Ww][Dd])"
  local secret_key="([A-Za-z0-9_.-]*${secret_suffix}|[Ss][Ee][Cc][Rr][Ee][Tt]|[Pp][Ww][Dd])"
  local kv_prefix="(^|[^A-Za-z0-9_./-])((\\\\?[\"'])?${secret_key}(\\\\?[\"'])?[[:space:]]*[:=][[:space:]]*)"
  local flag_prefix="(^|[^A-Za-z0-9_-])(--${secret_key}([[:space:]]+|=))"

  printf '%s\n' "$text" | sed -E \
    -e 's/(^|[^[:alnum:]_])[Dd][Aa][Pp][Ii][0-9a-fA-F]{16,}(-[0-9]+)?/\1[REDACTED]/g' \
    -e 's/(^|[^[:alnum:]_])[Dd][Oo][Ss][Ee][0-9a-fA-F]{16,}/\1[REDACTED]/g' \
    -e 's/(^|[^[:alnum:]_])ya29\.[0-9A-Za-z._-]+/\1[REDACTED]/g' \
    -e 's/(^|[^[:alnum:]_])eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}/\1[REDACTED]/g' \
    -e "s#([A-Za-z][A-Za-z0-9+.-]*://[^[:space:]/@?#'\"\\\\]+:)[^[:space:]/@#'\"\\\\]+(@)#\\1[REDACTED]\\2#g" \
    -e "s/([Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn](\\\\?[\"'])?[[:space:]]*[:=][[:space:]]*(\\\\?[\"'])?([Bb][Ee][Aa][Rr][Ee][Rr]|[Bb][Aa][Ss][Ii][Cc])[[:space:]]+)[^[:space:]\"'\\\\;,]+/\\1[REDACTED]/g" \
    -e 's/(^|[^[:alnum:]_])([Bb][Ee][Aa][Rr][Ee][Rr][[:space:]]+)[A-Za-z0-9._~+/=-]{8,}/\1\2[REDACTED]/g' \
    -e "s/${kv_prefix}\\\\\"([^\"\\\\]+)\\\\\"/\\1\\2\\\\\"[REDACTED]\\\\\"/g" \
    -e "s/${kv_prefix}\\\'([^'\\\\]+)\\\'/\\1\\2\\\\'[REDACTED]\\\\'/g" \
    -e "s/${kv_prefix}\"(([^\"\\\\]|\\\\.)+)\"/\\1\\2\"[REDACTED]\"/g" \
    -e "s/${kv_prefix}'([^']+)'/\\1\\2'[REDACTED]'/g" \
    -e "s/${kv_prefix}([^[:space:]\"'\\\\;,}&)]+)/\\1\\2[REDACTED]/g" \
    -e "s/${kv_prefix}\\\\\"[^\"\\\\]*\\\\?$/\\1\\2\\\\\"[REDACTED]/" \
    -e "s/${kv_prefix}\\\'[^'\\\\]*\\\\?$/\\1\\2\\\\'[REDACTED]/" \
    -e "s/${kv_prefix}\"(([^\"\\\\]|\\\\.)*)\\\\?$/\\1\\2\"[REDACTED]/" \
    -e "s/${kv_prefix}'[^']*$/\\1\\2'[REDACTED]/" \
    -e "s/${flag_prefix}\\\\\"([^\"\\\\]+)\\\\\"/\\1\\2\\\\\"[REDACTED]\\\\\"/g" \
    -e "s/${flag_prefix}\\\'([^'\\\\]+)\\\'/\\1\\2\\\\'[REDACTED]\\\\'/g" \
    -e "s/${flag_prefix}\"(([^\"\\\\]|\\\\.)+)\"/\\1\\2\"[REDACTED]\"/g" \
    -e "s/${flag_prefix}'([^']+)'/\\1\\2'[REDACTED]'/g" \
    -e "s/${flag_prefix}([^[:space:]\"'\\\\;-][^[:space:]\"'\\\\;,]*)/\\1\\2[REDACTED]/g" \
    -e "s/${flag_prefix}\\\\\"[^\"\\\\]*\\\\?$/\\1\\2\\\\\"[REDACTED]/" \
    -e "s/${flag_prefix}\\\'[^'\\\\]*\\\\?$/\\1\\2\\\\'[REDACTED]/" \
    -e "s/${flag_prefix}\"(([^\"\\\\]|\\\\.)*)\\\\?$/\\1\\2\"[REDACTED]/" \
    -e "s/${flag_prefix}'[^']*$/\\1\\2'[REDACTED]/"
}

add_check_result() {
  local name="$1"
  local status="$2"
  local detail
  local remediation=""
  detail="$(redact_diagnostic_secrets "$3")"
  if [[ -n "$4" ]]; then
    remediation="$(redact_diagnostic_secrets "$4")"
  fi

  CHECK_NAMES+=("$name")
  CHECK_STATUSES+=("$status")
  CHECK_DETAILS+=("$detail")
  CHECK_REMEDIATIONS+=("$remediation")
}

show_help() {
  cat << 'EOF'
Usage: doctor.sh [OPTIONS]

Diagnostic script for Agentic Migrations prerequisites and environment readiness.

OPTIONS:
  --java_path <path>
      Custom JDK executable path designated specifically for running the BQMS Validation tool.
      Overrides environment variable JAVA_HOME and system default java in $PATH.
      Note: BQMS Validation requires JDK version 11 through 21 (JDK 17 or 21 recommended).

  --validation_cli_path <path>
      Custom path to the BQMS Validation binary 'run'.
      Overrides default ~/bin/bqms-validation/run.

  --dbx_dump_path <path>
      Optional custom local binary override for 'dbx-dump'.
      By default, doctor.sh verifies that 'dbx-dump' is installed and executable on PATH.

  --workspace_dir <dir>
      Optional path to migration workspace root directory to verify workspace structure.

  --databricks_profile <profile>
      Specific Databricks CLI profile to verify for authentication.

  --tablemap_path <path>
      Optional local 'gcp-dama-tablemap' binary for the Snowflake workspace checks.
      By default, doctor.sh runs 'gcp-dama-tablemap' from PATH, else via 'uvx --from gcp-dama-tools[cli]>=0.1.0,<0.2'.

  --json
      Output structured JSON on stdout (enabled by default; stdout is reserved for JSON).

  -h, --help
      Display this help message and exit.

EXIT CODES:
  0   All required diagnostic checks passed.
  1   One or more diagnostic checks failed.

EXAMPLES:
  # Run standard checks
  ./doctor.sh

  # Run checks with explicit Java runtime for BQMS validation and custom CLI path
  ./doctor.sh --java_path /usr/lib/jvm/java-17-openjdk/bin/java --validation_cli_path /opt/bqms/bin/run
EOF
}

check_core_utilities() {
  local missing_tools=()
  local found_tools=()

  for tool in bash python3 uv databricks gcloud; do
    if command -v "$tool" >/dev/null 2>&1; then
      found_tools+=("$tool")
    else
      missing_tools+=("$tool")
    fi
  done

  local jq_status="missing (optional for formatted JSON)"
  if command -v jq >/dev/null 2>&1; then
    jq_status="installed"
  fi

  if [[ ${#missing_tools[@]} -eq 0 ]]; then
    add_check_result "core_system_utilities" "PASS" \
      "Required tools found: ${found_tools[*]:-}. jq status: ${jq_status}." ""
  else
    local rem="Install missing tools: ${missing_tools[*]:-} and ensure they are available in your PATH."
    add_check_result "core_system_utilities" "FAIL" \
      "Missing required tools: ${missing_tools[*]:-}. Installed tools: ${found_tools[*]:-}." "$rem"
  fi
}

check_validation_jdk() {
  local java_bin=""
  local source=""

  if [[ -n "$JAVA_PATH_ARG" ]]; then
    java_bin="$JAVA_PATH_ARG"
    source="--java_path flag"
  elif [[ -n "${JAVA_HOME:-}" ]]; then
    if [[ -f "${JAVA_HOME}/bin/java" && -x "${JAVA_HOME}/bin/java" ]]; then
      java_bin="${JAVA_HOME}/bin/java"
    fi
    source="JAVA_HOME env var"
  fi

  if [[ -z "$java_bin" ]]; then
    if command -v java >/dev/null 2>&1; then
      java_bin="$(command -v java)"
      source="system PATH"
    fi
  fi

  if [[ -z "$java_bin" || ! -x "$java_bin" ]]; then
    local rem="Specify a compatible JDK (version 11-21) via --java_path <path>."
    add_check_result "validation_jdk_compatibility" "FAIL" \
      "No executable Java binary found for BQMS Validation." "$rem"
    return
  fi

  local ver_output
  ver_output="$("$java_bin" -version 2>&1)"

  local ver_str=""
  if [[ "$ver_output" =~ version\ \"([0-9\._a-zA-Z-]+)\" ]]; then
    ver_str="${BASH_REMATCH[1]}"
  elif [[ "$ver_output" =~ ([0-9]+(\.[0-9]+)*) ]]; then
    ver_str="${BASH_REMATCH[1]}"
  fi

  local major_ver=0
  if [[ "$ver_str" =~ ^1\.([0-9]+) ]]; then
    major_ver="${BASH_REMATCH[1]}"
  elif [[ "$ver_str" =~ ^([0-9]+) ]]; then
    major_ver="${BASH_REMATCH[1]}"
  fi

  if [[ "$major_ver" -ge 11 && "$major_ver" -le 21 ]]; then
    add_check_result "validation_jdk_compatibility" "PASS" \
      "Validation JDK version $ver_str (Major $major_ver) at $java_bin (sourced from $source) is compatible." ""
  elif [[ "$major_ver" -ge 23 ]]; then
    local rem="JDK version $major_ver is incompatible with BQMS Validation due to Hadoop security manager changes. Please install JDK 17 or 21 and use --java_path."
    add_check_result "validation_jdk_compatibility" "FAIL" \
      "Validation JDK version $ver_str (Major $major_ver) at $java_bin is incompatible (>= 23)." "$rem"
  else
    local rem="Validation JDK major version $major_ver at $java_bin is outside recommended range (11-21). Please install JDK 17 or 21 and use --java_path."
    add_check_result "validation_jdk_compatibility" "FAIL" \
      "Validation JDK version $ver_str (Major $major_ver) at $java_bin is outside compatible range (11-21)." "$rem"
  fi
}

check_bqms_validation_cli() {
  local cli_bin=""
  local source=""

  if [[ -n "$VALIDATION_CLI_PATH_ARG" ]]; then
    cli_bin="$VALIDATION_CLI_PATH_ARG"
    source="--validation_cli_path flag"
  elif [[ -n "${HOME:-}" && -x "${HOME}/bin/bqms-validation/run" ]]; then
    cli_bin="${HOME}/bin/bqms-validation/run"
    source="default ~/bin/bqms-validation/run"
  fi

  if [[ -z "$cli_bin" || ! -x "$cli_bin" ]]; then
    local rem="Download and install BQMS validation CLI binary 'run' to ~/bin/bqms-validation/run or specify path with --validation_cli_path."
    add_check_result "bqms_validation_cli" "FAIL" \
      "BQMS Validation CLI binary 'run' not found at expected paths or not executable." "$rem"
    return
  fi

  if "$cli_bin" --help >/dev/null 2>&1; then
    add_check_result "bqms_validation_cli" "PASS" \
      "BQMS Validation CLI binary found and functional at $cli_bin (sourced from $source)." ""
  else
    local rem="Verify binary permissions and dependencies for BQMS Validation CLI at $cli_bin."
    add_check_result "bqms_validation_cli" "FAIL" \
      "BQMS Validation CLI binary at $cli_bin failed when executing --help." "$rem"
  fi
}

check_dbx_dumper_cli() {
  local cli_bin=""
  local source=""

  if [[ -n "$DBX_DUMP_PATH_ARG" ]]; then
    cli_bin="$DBX_DUMP_PATH_ARG"
    source="--dbx_dump_path flag"
  elif command -v dbx-dump >/dev/null 2>&1; then
    cli_bin="$(command -v dbx-dump)"
    source="system PATH"
  fi

  if [[ -n "$cli_bin" ]]; then
    if [[ ! -x "$cli_bin" ]]; then
      local rem="Verify binary path and permissions for dbx-dump at $cli_bin, or install dbx-dumper using the ## Tool Bootstrap commands in gcp-da-migration-doctor."
      add_check_result "dbx_dumper_cli" "FAIL" \
        "Databricks Dumper CLI binary at $cli_bin is not executable." "$rem"
      return
    fi

    if "$cli_bin" --help >/dev/null 2>&1; then
      add_check_result "dbx_dumper_cli" "PASS" \
        "Databricks Dumper CLI binary 'dbx-dump' found and functional at $cli_bin (sourced from $source)." ""
    else
      local rem="Verify binary permissions and Python dependencies for dbx-dump at $cli_bin."
      add_check_result "dbx_dumper_cli" "FAIL" \
        "Databricks Dumper CLI binary at $cli_bin failed when executing --help." "$rem"
    fi
    return
  fi

  local rem="Install dbx-dumper ('uv tool install \"dbx-dumper>=0.1.5,<0.2\"', see ## Tool Bootstrap in gcp-da-migration-doctor) so dbx-dump is on PATH, or specify a local binary via --dbx_dump_path."
  add_check_result "dbx_dumper_cli" "FAIL" \
    "dbx-dump is not installed on PATH." "$rem"
}

check_migration_cli_tools() {
  local missing_tools=()
  local broken_tools=()
  local found_tools=()
  local tablemap_override="$TABLEMAP_PATH_ARG"
  local tablemap_override_note=""

  local tool
  for tool in \
    gcp-dama-tablemap \
    gcp-dama-action-ledger \
    gcp-dama-validate-metadata \
    gcp-dama-validate-gcp-metadata \
    gcp-dama-code-lineage \
    gcp-spark-utils \
    gcp-spark-utils-mapper-cli; do
    if [[ "$tool" == "gcp-dama-tablemap" && -n "$tablemap_override" ]]; then
      if [[ -f "$tablemap_override" && -x "$tablemap_override" ]]; then
        found_tools+=("$tool")
      else
        missing_tools+=("$tool")
        tablemap_override_note=" Configured gcp-dama-tablemap override at '${tablemap_override}' is not an executable file."
      fi
    elif command -v "$tool" >/dev/null 2>&1; then
      if [[ "$tool" == "gcp-spark-utils-mapper-cli" ]]; then
        # absl.app exits 1 on --help; --only_check_flags verifies [cli] (absl) and exits 0.
        if "$tool" --only_check_flags >/dev/null 2>&1; then
          found_tools+=("$tool")
        else
          broken_tools+=("${tool} (missing [cli] extra or broken install)")
        fi
      elif [[ "$tool" == "gcp-dama-code-lineage" ]]; then
        if "$tool" --help >/dev/null 2>&1; then
          found_tools+=("$tool")
        else
          broken_tools+=("${tool} (missing [lineage] extra or broken install)")
        fi
      else
        found_tools+=("$tool")
      fi
    else
      missing_tools+=("$tool")
    fi
  done

  if [[ ${#missing_tools[@]} -eq 0 && ${#broken_tools[@]} -eq 0 ]]; then
    add_check_result "migration_cli_tools" "PASS" \
      "Required migration CLI tools found on PATH: ${found_tools[*]}." ""
  else
    local found_summary="none"
    if [[ ${#found_tools[@]} -gt 0 ]]; then
      found_summary="${found_tools[*]}"
    fi
    local details=""
    if [[ ${#missing_tools[@]} -gt 0 ]]; then
      details="Missing migration CLI tools on PATH: ${missing_tools[*]}."
    fi
    if [[ ${#broken_tools[@]} -gt 0 ]]; then
      local broken_str
      broken_str="$(IFS='; '; echo "${broken_tools[*]}")"
      if [[ -n "$details" ]]; then
        details="${details} Non-functional CLI tools: ${broken_str}."
      else
        details="Non-functional migration CLI tools: ${broken_str}."
      fi
    fi
    details="${details} Found: ${found_summary}.${tablemap_override_note}"
    local rem="Install missing migration CLIs using the ## Tool Bootstrap commands in gcp-da-migration-doctor and ensure your uv tool bin directory (such as ~/.local/bin) is on PATH."
    add_check_result "migration_cli_tools" "FAIL" "$details" "$rem"
  fi
}

# Passes only for a Databricks CLI profile: `--databricks_profile`, else
# `DATABRICKS_CONFIG_PROFILE`, else any listed profile. `DATABRICKS_HOST`,
# `DATABRICKS_TOKEN` and a `DATABRICKS_CONFIG_PROFILE` other than
# `--databricks_profile` can override that profile, and the development guards
# refuse them, so any of them makes the check a WARN at best.
check_databricks_auth() {
  local profiles="" profiles_out
  if command -v databricks >/dev/null 2>&1 && \
     profiles_out="$(databricks auth profiles 2>/dev/null)"; then
    # Profile names, without the header row, blank lines and CRs. The `Valid`
    # column is intentionally not filtered: Databricks CLI runs a live network
    # check and prints `NO` when offline or behind a VPN as well as when a
    # token is expired.
    profiles="$(printf '%s\n' "$profiles_out" | awk '
      {
        sub(/\r$/, "")
        if (!NF) next
        if (!seen) {
          seen = 1
          if ($1 == "Name" && $2 == "Host") next
        }
        print $1
      }')"
  fi

  local requested_profile="${DATABRICKS_PROFILE_ARG:-${DATABRICKS_CONFIG_PROFILE:-}}"
  local from_env=0
  if [[ -z "$DATABRICKS_PROFILE_ARG" && -n "${DATABRICKS_CONFIG_PROFILE:-}" ]]; then
    from_env=1
  fi

  local found=0 found_msg missing_msg
  if [[ -n "$requested_profile" ]]; then
    found_msg="Databricks profile '$requested_profile' is configured."
    if [[ $from_env -eq 1 ]]; then
      missing_msg="Databricks profile '$requested_profile' (from DATABRICKS_CONFIG_PROFILE) is not configured."
    else
      missing_msg="Databricks profile '$requested_profile' is not configured."
    fi
    if [[ -n "$profiles" ]]; then
      local profile
      while IFS= read -r profile; do
        if [[ "$profile" == "$requested_profile" ]]; then
          found=1
          break
        fi
      done <<< "$profiles"
    fi
  else
    found_msg="Databricks CLI authentication profile(s) detected."
    missing_msg="No Databricks CLI authentication profiles detected."
    if [[ -n "$profiles" ]]; then
      found=1
    fi
  fi

  # Names of the set variables that override the profile, as "A, B and C".
  local overrides=""
  if [[ -n "${DATABRICKS_HOST:-}" ]]; then
    overrides="DATABRICKS_HOST"
  fi
  if [[ -n "${DATABRICKS_TOKEN:-}" ]]; then
    overrides="${overrides:+${overrides}, }DATABRICKS_TOKEN"
  fi
  if [[ -n "$DATABRICKS_PROFILE_ARG" && -n "${DATABRICKS_CONFIG_PROFILE:-}" && \
        "$DATABRICKS_CONFIG_PROFILE" != "$DATABRICKS_PROFILE_ARG" ]]; then
    overrides="${overrides:+${overrides}, }DATABRICKS_CONFIG_PROFILE"
  fi
  if [[ "$overrides" == *", "* ]]; then
    overrides="${overrides%, *} and ${overrides##*, }"
  fi

  local guards_label="development guards (e.g. gcp-dama-cross-env-runner, gcp-am-prepare-test-data)"
  if [[ $found -eq 1 ]]; then
    if [[ -z "$overrides" ]]; then
      add_check_result "databricks_auth" "PASS" "$found_msg" ""
    else
      add_check_result "databricks_auth" "WARN" \
        "${found_msg} The environment also sets ${overrides}, which can override the profile and which the ${guards_label} refuse." \
        "Unset ${overrides} so the Databricks CLI and ${guards_label} use the configured profile."
    fi
    return
  fi

  local rem="Run 'databricks auth login --host <workspace-url> --profile ${requested_profile:-<name>}' to authenticate the Databricks CLI with OAuth"
  if [[ $from_env -eq 1 ]]; then
    rem="${rem} (or unset DATABRICKS_CONFIG_PROFILE)"
  fi
  if [[ -n "$overrides" ]]; then
    rem="${rem}, then unset ${overrides}"
  fi
  if [[ -z "$requested_profile" && -n "${DATABRICKS_HOST:-}" && -n "${DATABRICKS_TOKEN:-}" ]]; then
    add_check_result "databricks_auth" "WARN" \
      "${missing_msg} The environment sets ${overrides}, which the ${guards_label} refuse." "${rem}."
    return
  fi
  add_check_result "databricks_auth" "FAIL" "$missing_msg" "${rem}."
}

check_gcp_adc() {
  local adc_file=""
  local adc_source=""
  local display_adc_file=""
  local cloudsdk_empty=0
  if [[ -n "${GOOGLE_APPLICATION_CREDENTIALS:-}" ]]; then
    adc_file="$GOOGLE_APPLICATION_CREDENTIALS"
    adc_source="GOOGLE_APPLICATION_CREDENTIALS"
    display_adc_file='$GOOGLE_APPLICATION_CREDENTIALS'
  elif [[ -n "${CLOUDSDK_CONFIG+x}" && -z "$CLOUDSDK_CONFIG" ]]; then
    cloudsdk_empty=1
    adc_source="CLOUDSDK_CONFIG"
  elif [[ -n "${CLOUDSDK_CONFIG:-}" ]]; then
    adc_file="${CLOUDSDK_CONFIG%/}/application_default_credentials.json"
    adc_source="CLOUDSDK_CONFIG"
    display_adc_file='$CLOUDSDK_CONFIG/application_default_credentials.json'
  elif [[ -n "${HOME:-}" ]]; then
    adc_file="${HOME%/}/.config/gcloud/application_default_credentials.json"
    adc_source="HOME"
    display_adc_file='~/.config/gcloud/application_default_credentials.json'
  fi

  local has_adc=0
  if [[ -n "$adc_file" && -f "$adc_file" &&
    -r "$adc_file" && -s "$adc_file" ]]; then
    has_adc=1
  fi

  local account=""
  local gcloud_cfg_dir=""
  if [[ -n "${CLOUDSDK_CONFIG:-}" ]]; then
    gcloud_cfg_dir="$CLOUDSDK_CONFIG"
  elif [[ -z "${CLOUDSDK_CONFIG+x}" && -n "${HOME:-}" ]]; then
    gcloud_cfg_dir="${HOME%/}/.config/gcloud"
  fi
  if command -v gcloud >/dev/null 2>&1 &&
    [[ -n "$gcloud_cfg_dir" && -d "$gcloud_cfg_dir" ]]; then
    local raw_account=""
    local acct_re='^[A-Za-z0-9][A-Za-z0-9._%+-]*'
    acct_re+='@[A-Za-z0-9.-]+\.[A-Za-z0-9-]{2,}$'
    if raw_account="$(
      CLOUDSDK_CORE_DISABLE_PROMPTS=1 \
      CLOUDSDK_CORE_DISABLE_FILE_LOGGING=1 \
      CLOUDSDK_CORE_DISABLE_USAGE_REPORTING=true \
        gcloud config get-value account </dev/null 2>/dev/null
    )"; then
      local LC_ALL=C
      if [[ "${#raw_account}" -le 254 &&
        "$raw_account" != *$'\n'* &&
        "$raw_account" =~ $acct_re ]]; then
        account="$raw_account"
      fi
    fi
  fi

  if [[ $has_adc -eq 1 ]]; then
    local pass_detail="GCP Application Default Credentials file"
    if [[ "$adc_source" == "HOME" ]]; then
      pass_detail+=" found at $display_adc_file"
    else
      pass_detail+=" found via $display_adc_file"
    fi
    if [[ -n "$account" ]]; then
      pass_detail+=" and active gcloud account set ($account)"
    fi
    pass_detail+="."
    local default_home_adc=""
    if [[ -n "${HOME:-}" ]]; then
      default_home_adc="${HOME%/}/.config/gcloud"
      default_home_adc+="/application_default_credentials.json"
    fi
    if [[ "$adc_source" == "CLOUDSDK_CONFIG" ]] &&
      { [[ -z "$default_home_adc" ]] ||
        [[ ! "$adc_file" -ef "$default_home_adc" ]]; }; then
      local tf_note=" Go libraries used by Terraform ignore CLOUDSDK_CONFIG"
      tf_note+=" and may use different credentials or fail to authenticate."
      local export_cmd
      export_cmd='adc_dir="$(CDPATH= cd -- "${CLOUDSDK_CONFIG:?}" >/dev/null'
      export_cmd+=' && pwd -P)" && export GOOGLE_APPLICATION_CREDENTIALS='
      export_cmd+='"${adc_dir%/}/application_default_credentials.json"'
      local warn_rem="Run '${export_cmd}' so Python, Java, and"
      warn_rem+=" Go (Terraform) all use the same ADC file."
      add_check_result "gcp_adc_credentials" "WARN" \
        "${pass_detail}${tf_note}" "$warn_rem"
      return
    fi
    add_check_result "gcp_adc_credentials" "PASS" "$pass_detail" ""
    return
  fi

  local adc_state="missing"
  if [[ -n "$adc_file" && -e "$adc_file" ]]; then
    adc_state="empty, unreadable, or not a regular file"
  fi

  local account_detail="and no active gcloud account detected."
  local login_suffix=", and run 'gcloud auth login'"
  if [[ -n "$account" ]]; then
    account_detail="active gcloud account ($account) alone does not"
    account_detail+=" satisfy ADC."
    login_suffix=""
  fi

  local details=""
  local rem=""
  if [[ "$adc_source" == "GOOGLE_APPLICATION_CREDENTIALS" ]]; then
    details="GOOGLE_APPLICATION_CREDENTIALS is $adc_state"
    rem="Update GOOGLE_APPLICATION_CREDENTIALS to point to an existing"
    rem+=" readable non-empty ADC JSON file, or unset"
    rem+=" GOOGLE_APPLICATION_CREDENTIALS before running"
    rem+=" 'gcloud auth application-default login'${login_suffix}."
  elif [[ $cloudsdk_empty -eq 1 ]]; then
    details="CLOUDSDK_CONFIG is set but empty"
    details+=" (Python google-auth resolves"
    details+=" ./application_default_credentials.json in the current"
    details+=" directory and Java google-auth-library-java resolves"
    details+=" /application_default_credentials.json instead of"
    details+=" ~/.config/gcloud/application_default_credentials.json)"
    rem="Run 'unset CLOUDSDK_CONFIG' before running"
    rem+=" 'gcloud auth application-default login'${login_suffix}, or set"
    rem+=" GOOGLE_APPLICATION_CREDENTIALS to an existing readable"
    rem+=" non-empty ADC JSON file."
  elif [[ -z "$adc_file" ]]; then
    details="No GCP Application Default Credentials path could be resolved"
    details+=" (GOOGLE_APPLICATION_CREDENTIALS, CLOUDSDK_CONFIG, and HOME"
    details+=" are unset or empty)"
    rem="Set GOOGLE_APPLICATION_CREDENTIALS to an existing readable"
    rem+=" non-empty ADC JSON file, or set CLOUDSDK_CONFIG or HOME and run"
    rem+=" 'gcloud auth application-default login'${login_suffix}."
  else
    local adc_login_hint=""
    if [[ "$adc_source" == "CLOUDSDK_CONFIG" ]]; then
      adc_login_hint=" (or verify CLOUDSDK_CONFIG)"
    fi
    details="GCP Application Default Credentials file ($display_adc_file)"
    details+=" is $adc_state"
    rem="Run 'gcloud auth application-default login'${adc_login_hint}"
    rem+=" to configure Application Default Credentials${login_suffix}."
  fi

  if [[ -n "$account" ]]; then
    details="${details}; ${account_detail}"
  else
    details="${details} ${account_detail}"
  fi
  add_check_result "gcp_adc_credentials" "FAIL" "$details" "$rem"
}

check_workspace_dir() {
  if [[ -z "$WORKSPACE_DIR_ARG" ]]; then
    return
  fi

  if [[ -d "$WORKSPACE_DIR_ARG" ]]; then
    add_check_result "workspace_structure" "PASS" \
      "Workspace directory exists at $WORKSPACE_DIR_ARG." ""
  else
    local rem="Create workspace directory at $WORKSPACE_DIR_ARG or specify correct path with --workspace_dir."
    add_check_result "workspace_structure" "FAIL" \
      "Workspace directory does not exist at $WORKSPACE_DIR_ARG." "$rem"
  fi
}

check_validation_config() {
  local search_dir="${WORKSPACE_DIR_ARG:-.}"
  if [[ ! -d "$search_dir" ]]; then
    return
  fi

  local config_files=()
  while IFS= read -r -d '' file; do
    config_files+=("$file")
  done < <(find "$search_dir" -type f \( -name "validation-config*.yaml" -o -name "validation-config*.yml" \) -print0 2>/dev/null)

  if [[ ${#config_files[@]} -eq 0 ]]; then
    add_check_result "validation_config_arrow" "PASS" \
      "No validation-config*.yaml files found in workspace." ""
    return
  fi

  local missing_arrow_files=()
  for cfg in "${config_files[@]}"; do
    if grep -q "httpPath" "$cfg" 2>/dev/null; then
      if grep "httpPath" "$cfg" | grep -v -q "EnableArrow=0"; then
        missing_arrow_files+=("$cfg")
      fi
    fi
  done

  if [[ ${#missing_arrow_files[@]} -eq 0 ]]; then
    add_check_result "validation_config_arrow" "PASS" \
      "Databricks connection configurations in validation-config file(s) include ';EnableArrow=0'." ""
  else
    local rem="Append ';EnableArrow=0' to httpPath in: ${missing_arrow_files[*]} to prevent Arrow deserialization memory errors on JDK 17+."
    add_check_result "validation_config_arrow" "WARN" \
      "Databricks httpPath in validation config missing ';EnableArrow=0' parameter in: ${missing_arrow_files[*]}." "$rem"
  fi
}

check_validation_config_secrets() {
  local search_dir="${WORKSPACE_DIR_ARG:-.}"
  if [[ ! -d "$search_dir" ]]; then
    return
  fi

  local config_files=()
  while IFS= read -r -d '' file; do
    config_files+=("$file")
  done < <(find "$search_dir" -type f \( -name "validation-config*.yaml" -o -name "validation-config*.yml" \
    -o -path "*/validation_config/connections.yaml" -o -path "*/validation_config/connections.yml" \) -print0 2>/dev/null)

  if [[ ${#config_files[@]} -eq 0 ]]; then
    add_check_result "validation_config_secrets" "PASS" \
      "No validation-config*.yaml or validation_config/connections.yaml files found in workspace." ""
    return
  fi

  # The same pattern as the pre-read check in gcp-bqms-validation (Credentials):
  # any password, client_secret/clientSecret/azure_client_secret, or token key
  # (quoted or not, block or flow style), any line with a dapi/dose secret
  # (commented out or not), and inline JDBC secret parameters. passwordSecret
  # keys, `user: token`, and commented-out keys without a token don't match.
  local secret_re="(^|[{,])[[:space:]]*[\"']?(password|client_secret|clientSecret|azure_client_secret|token)[\"']?[[:space:]]*:|(^|[^[:alnum:]])(dapi|dose)[0-9a-f]{32}|[;&?]([Pp][Ww][Dd]|[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd]|Auth_ClientSecret|Auth_AccessToken|OAuth2Secret|OAuth2AccessToken)="

  local findings=()
  local cfg line_no
  for cfg in "${config_files[@]}"; do
    # Only line numbers leave this pipeline, so no value is ever printed.
    while IFS= read -r line_no; do
      findings+=("${cfg}:${line_no}")
    done < <(grep -nE "$secret_re" "$cfg" 2>/dev/null | cut -d: -f1)
  done

  if [[ ${#findings[@]} -eq 0 ]]; then
    add_check_result "validation_config_secrets" "PASS" \
      "No Databricks tokens, client_secret, or password keys found in validation config file(s)." ""
  else
    local rem="Remove the credential line or parameter from the file yourself (don't paste it anywhere), rotate the credential in Databricks or your identity provider (such as Microsoft Entra ID for azure_client_secret) if it was real, and supply credentials with BQMS_VALIDATION_<CONNECTION>_PASSWORD (connection name uppercased, e.g. BQMS_VALIDATION_SOURCE_PASSWORD) exported in your own terminal before starting (or restarting) the agent, or with passwordSecret (Secret Manager) for shared, CI or production configs."
    add_check_result "validation_config_secrets" "WARN" \
      "Inline credential (token, client_secret, or password) in validation config at: ${findings[*]}." "$rem"
  fi
}

# Package and index that provide `gcp-dama-tablemap` when it isn't installed.
TABLEMAP_PACKAGE="gcp-dama-tools[cli]>=0.1.0,<0.2"

# Sets TABLEMAP_CMD to the command that runs `gcp-dama-tablemap`: the
# --tablemap_path flag, `gcp-dama-tablemap` in PATH, then
# `uvx --from gcp-dama-tools[cli]>=0.1.0,<0.2`. Returns 1 (with
# TABLEMAP_CMD_ERROR set) when none of them is usable.
resolve_tablemap_cmd() {
  TABLEMAP_CMD=()
  TABLEMAP_CMD_ERROR=""
  local cli_bin="$TABLEMAP_PATH_ARG"
  if [[ -n "$cli_bin" ]]; then
    if [[ ! -f "$cli_bin" || ! -x "$cli_bin" ]]; then
      TABLEMAP_CMD_ERROR="gcp-dama-tablemap binary at $cli_bin is not executable."
      return 1
    fi
    TABLEMAP_CMD=("$cli_bin")
  elif command -v gcp-dama-tablemap >/dev/null 2>&1; then
    TABLEMAP_CMD=("gcp-dama-tablemap")
  elif command -v uvx >/dev/null 2>&1; then
    TABLEMAP_CMD=(uvx -q --from "$TABLEMAP_PACKAGE" gcp-dama-tablemap)
  else
    TABLEMAP_CMD_ERROR="Neither gcp-dama-tablemap nor uvx is in PATH."
    return 1
  fi
}

# Returns 0 if the workspace has Snowflake systems or Snowflake directories.
has_snowflake_workspace_files() {
  local search_dir="$1"
  if [[ -f "${search_dir}/source/environments.yaml" ]] && \
     grep -Eiq "^[[:space:]-]*technology[[:space:]]*:[[:space:]]*[\"']?snowflake" \
       "${search_dir}/source/environments.yaml" 2>/dev/null; then
    return 0
  fi
  local dir
  for dir in "${search_dir}/migration/table-mappings/snowflake" \
             "${search_dir}/mappings/snowflake" \
             "${search_dir}"/source/*/snowflake; do
    if [[ -d "$dir" ]]; then
      return 0
    fi
  done
  return 1
}

# Runs `gcp-dama-tablemap check-snowflake --json` on the workspace and adds one
# result per helper check, named `snowflake_<check>` (`snowflake_systems` keeps
# its name), with the status the helper reported (PASS, WARN or FAIL).
# The helper owns the checks: reference-environment scope, `${VAR}` resolution,
# dump discovery (directory or zip), BQMS file-name collisions and missing
# tables. Mapping configs are not validated, because BQMS validates them.
run_snowflake_check_helper() {
  local search_dir="$1"
  local rem_install="Install gcp-dama-tools ('uv tool install \"gcp-dama-tools[cli,lineage]>=0.1.0,<0.2\"', see ## Tool Bootstrap in gcp-da-migration-doctor) or ensure uvx can run 'uvx --from ${TABLEMAP_PACKAGE} gcp-dama-tablemap' from PyPI, or point --tablemap_path at a gcp-dama-tablemap binary."

  if ! resolve_tablemap_cmd; then
    add_check_result "snowflake_workspace_readiness" "FAIL" \
      "Cannot run 'gcp-dama-tablemap check-snowflake': ${TABLEMAP_CMD_ERROR}" "$rem_install"
    return
  fi

  local err_file
  err_file="$(mktemp)"
  local helper_out helper_rc
  helper_out="$("${TABLEMAP_CMD[@]}" check-snowflake --project-root "$search_dir" --json \
    </dev/null 2>"$err_file")"
  helper_rc=$?
  local helper_err
  helper_err="$(redact_diagnostic_secrets "$(tail -n 1 "$err_file")" | cut -c1-300)"
  rm -f "$err_file"

  local parsed=""
  if [[ $helper_rc -le 1 ]]; then
    parsed="$(printf '%s' "$helper_out" | python3 -c '
import json
import sys

data = json.load(sys.stdin)
for check in data["checks"]:
  scope = ""
  if check.get("namespace"):
    scope = "[%s/%s] " % (check.get("environment") or "", check["namespace"])
  fields = (
      check.get("status") or "",
      check.get("name") or "",
      scope + (check.get("message") or ""),
      check.get("remediation") or "-",
  )
  print("\t".join(" ".join(str(f).split()) for f in fields))
' 2>/dev/null)"
  fi

  if [[ -z "$parsed" ]]; then
    add_check_result "snowflake_workspace_readiness" "FAIL" \
      "'gcp-dama-tablemap check-snowflake' exited with code ${helper_rc} without a JSON report. ${helper_err}" \
      "$rem_install"
    return
  fi

  local st name msg rem has_fail=0
  while IFS=$'\t' read -r st name msg rem; do
    case "$st" in
      PASS|WARN|FAIL) ;;
      *) st="FAIL" ;;
    esac
    [[ "$st" == "FAIL" ]] && has_fail=1
    [[ "$st" == "PASS" || "$rem" == "-" ]] && rem=""
    [[ "$name" == snowflake_* ]] || name="snowflake_${name}"
    add_check_result "$name" "$st" "$msg" "$rem"
  done <<< "$parsed"

  if [[ $helper_rc -eq 1 && $has_fail -eq 0 ]]; then
    add_check_result "snowflake_workspace_readiness" "FAIL" \
      "'gcp-dama-tablemap check-snowflake' exited with code 1 but reported no failed check." \
      "Run 'gcp-dama-tablemap check-snowflake --project-root ${search_dir}' to see the failure."
  fi
}

check_snowflake_workspace() {
  local search_dir="${WORKSPACE_DIR_ARG:-.}"
  if [[ ! -d "$search_dir" ]]; then
    return
  fi

  local has_snowflake=0
  if has_snowflake_workspace_files "$search_dir"; then
    has_snowflake=1
  fi
  local has_bqms=0
  if [[ -f "${search_dir}/gcp/environments.yaml" ]] && \
     grep -Eq '^[[:space:]]*bqms[[:space:]]*:' "${search_dir}/gcp/environments.yaml" 2>/dev/null; then
    has_bqms=1
  fi

  if [[ $has_snowflake -eq 0 && $has_bqms -eq 0 ]]; then
    if [[ -n "$WORKSPACE_DIR_ARG" ]]; then
      add_check_result "snowflake_workspace_readiness" "PASS" \
        "No Snowflake systems, mappings, or BQMS settings configured in workspace." ""
    fi
    return
  fi

  # BQMS metadata translation (gcp-dama-tablemap build) shells out to gcloud.
  if [[ $has_bqms -eq 1 ]]; then
    if command -v gcloud >/dev/null 2>&1 && \
       CLOUDSDK_CORE_DISABLE_PROMPTS=1 gcloud alpha bq translation translate-metadata --help \
         </dev/null >/dev/null 2>&1; then
      add_check_result "snowflake_bqms_gcloud" "PASS" \
        "'gcloud alpha bq translation translate-metadata' is available for the bqms block in gcp/environments.yaml." ""
    else
      add_check_result "snowflake_bqms_gcloud" "FAIL" \
        "bqms block is configured in gcp/environments.yaml, but 'gcloud alpha bq translation translate-metadata' is not available." \
        "Install Google Cloud SDK alpha components ('gcloud components install alpha')."
    fi
  fi

  if [[ $has_snowflake -eq 1 ]]; then
    run_snowflake_check_helper "$search_dir"
  fi
}

# Escapes JSON special characters and ASCII control bytes (0x01-0x1f).
# Uses LC_ALL=C so multi-byte UTF-8 sequences pass through unchanged.
json_escape() {
  LC_ALL=C awk '
    BEGIN {
      ORS = ""
      for (i = 1; i < 32; i++) {
        c = sprintf("%c", i)
        if (i == 8) esc[c] = "\\b"
        else if (i == 9) esc[c] = "\\t"
        else if (i == 10) esc[c] = "\\n"
        else if (i == 12) esc[c] = "\\f"
        else if (i == 13) esc[c] = "\\r"
        else esc[c] = sprintf("\\u%04x", i)
      }
      esc["\\"] = "\\\\"
      esc["\""] = "\\\""
    }
    NR > 1 { print "\\n" }
    {
      n = length($0)
      for (i = 1; i <= n; i++) {
        ch = substr($0, i, 1)
        print (ch in esc) ? esc[ch] : ch
      }
    }
  '
}

generate_json_output() {
  local overall_status="$1"
  local json="{"$'\n'"  \"status\": \"${overall_status}\","$'\n'"  \"checks\": ["$'\n'

  local count=${#CHECK_NAMES[@]}
  for (( i=0; i<count; i++ )); do
    local name="${CHECK_NAMES[i]}"
    local st="${CHECK_STATUSES[i]}"
    local det="${CHECK_DETAILS[i]}"
    local rem="${CHECK_REMEDIATIONS[i]}"

    det="$(printf '%s.' "$det" | json_escape)"
    det="${det%.}"
    rem="$(printf '%s.' "$rem" | json_escape)"
    rem="${rem%.}"

    json+="    {"$'\n'
    json+="      \"name\": \"${name}\","$'\n'
    json+="      \"status\": \"${st}\","$'\n'
    json+="      \"details\": \"${det}\","$'\n'
    if [[ -n "$rem" ]]; then
      json+="      \"remediation\": \"${rem}\""$'\n'
    else
      json+="      \"remediation\": null"$'\n'
    fi
    json+="    }"
    if [[ "$i" -lt $((count - 1)) ]]; then
      json+=","
    fi
    json+=$'\n'
  done
  json+="  ]"$'\n'
  json+="}"

  if command -v jq >/dev/null 2>&1; then
    printf '%s\n' "$json" | jq '.' 2>/dev/null || printf '%s\n' "$json"
  else
    printf '%s\n' "$json"
  fi
}

generate_stderr_output() {
  echo "### Diagnostic Summary" >&2
  echo >&2

  local count=${#CHECK_NAMES[@]}
  for (( i=0; i<count; i++ )); do
    if [[ $i -gt 0 ]]; then
      echo >&2
    fi
    local name="${CHECK_NAMES[i]}"
    local st="${CHECK_STATUSES[i]}"
    local det="${CHECK_DETAILS[i]}"
    local rem="${CHECK_REMEDIATIONS[i]}"

    local status_bracket=""
    case "$st" in
      PASS)
        status_bracket="[✓]"
        ;;
      FAIL)
        status_bracket="[✗]"
        ;;
      WARN)
        status_bracket="[!]"
        ;;
    esac

    local title=""
    case "$name" in
      core_system_utilities)
        title="Core System Utilities"
        ;;
      validation_jdk_compatibility)
        title="Validation JDK Compatibility"
        ;;
      bqms_validation_cli)
        title="BQMS Validation CLI"
        ;;
      dbx_dumper_cli)
        title="Databricks Dumper CLI"
        ;;
      migration_cli_tools)
        title="Migration CLI Tools"
        ;;
      databricks_auth)
        title="Databricks Authentication"
        ;;
      gcp_adc_credentials)
        title="GCP ADC Credentials"
        ;;
      workspace_structure)
        title="Workspace Structure"
        ;;
      validation_config_arrow)
        title="Validation Config Arrow"
        ;;
      validation_config_secrets)
        title="Validation Config Secrets"
        ;;
      snowflake_workspace_readiness)
        title="Snowflake Workspace Readiness"
        ;;
      snowflake_bqms_gcloud)
        title="Snowflake BQMS gcloud Command"
        ;;
      snowflake_systems)
        title="Snowflake Systems"
        ;;
      snowflake_namespace)
        title="Snowflake Namespace"
        ;;
      snowflake_mappings_dir)
        title="Snowflake Compiled Mappings"
        ;;
      snowflake_metadata_dump)
        title="Snowflake Metadata Dump"
        ;;
      snowflake_dump_tables)
        title="Snowflake Dump Tables"
        ;;
      snowflake_dump_collisions)
        title="Snowflake Dump Collisions"
        ;;
      snowflake_missing_tables)
        title="Snowflake Missing Tables"
        ;;
      *)
        title="$name"
        ;;
    esac

    echo "${status_bracket} ${title} ( ${name} )" >&2

    local indent=""
    local bullet=""
    if [[ "$st" == "PASS" ]]; then
      indent="     "
      bullet="- "
    else
      indent="       "
      bullet="! "
    fi

    # Read each line of details and print
    local line_idx=0
    while IFS= read -r line; do
      if [[ -z "$line" ]]; then continue; fi
      if [[ $line_idx -eq 0 ]]; then
        echo "${indent}${bullet}${line}" >&2
      else
        echo "${indent}  ${line}" >&2
      fi
      line_idx=$((line_idx + 1))
    done <<< "$det"

    # Read each line of remediation and print if WARN/FAIL
    if [[ -n "$rem" && "$st" != "PASS" ]]; then
      line_idx=0
      while IFS= read -r line; do
        if [[ -z "$line" ]]; then continue; fi
        if [[ $line_idx -eq 0 ]]; then
          echo "${indent}${bullet}${line}" >&2
        else
          echo "${indent}  ${line}" >&2
        fi
        line_idx=$((line_idx + 1))
      done <<< "$rem"
    fi
  done
}

main() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --java_path)
        if [[ $# -lt 2 ]]; then
          echo "Error: --java_path requires a path argument." >&2
          exit 1
        fi
        JAVA_PATH_ARG="$2"
        shift 2
        ;;
      --validation_cli_path)
        if [[ $# -lt 2 ]]; then
          echo "Error: --validation_cli_path requires a path argument." >&2
          exit 1
        fi
        VALIDATION_CLI_PATH_ARG="$2"
        shift 2
        ;;
      --dbx_dump_path)
        if [[ $# -lt 2 ]]; then
          echo "Error: --dbx_dump_path requires a path argument." >&2
          exit 1
        fi
        DBX_DUMP_PATH_ARG="$2"
        shift 2
        ;;
      --workspace_dir)
        if [[ $# -lt 2 ]]; then
          echo "Error: --workspace_dir requires a directory argument." >&2
          exit 1
        fi
        WORKSPACE_DIR_ARG="$2"
        shift 2
        ;;
      --databricks_profile)
        if [[ $# -lt 2 ]]; then
          echo "Error: --databricks_profile requires a profile name argument." >&2
          exit 1
        fi
        DATABRICKS_PROFILE_ARG="$2"
        shift 2
        ;;
      --tablemap_path)
        if [[ $# -lt 2 ]]; then
          echo "Error: --tablemap_path requires a path argument." >&2
          exit 1
        fi
        TABLEMAP_PATH_ARG="$2"
        shift 2
        ;;
      --json)
        shift
        ;;
      -h|--help)
        show_help
        exit 0
        ;;
      *)
        echo "Error: Unknown option $1" >&2
        show_help >&2
        exit 1
        ;;
    esac
  done

  check_core_utilities
  check_validation_jdk
  check_bqms_validation_cli
  check_dbx_dumper_cli
  check_migration_cli_tools
  check_databricks_auth
  check_gcp_adc
  check_workspace_dir
  check_validation_config
  check_validation_config_secrets
  check_snowflake_workspace

  local overall_status="PASS"
  for st in "${CHECK_STATUSES[@]}"; do
    if [[ "$st" == "FAIL" ]]; then
      overall_status="FAIL"
      break
    fi
  done

  generate_stderr_output "$overall_status"
  generate_json_output "$overall_status"

  if [[ "$overall_status" == "FAIL" ]]; then
    exit 1
  else
    exit 0
  fi
}

main "$@"
