#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: tools/amazon_import/generate_monthly_delivery_report.sh <YYYY_MM|source-dir> [output-dir]" >&2
  exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
DEFAULT_MANIFEST_BASE="/Users/JoseManuel.Gilperez/Documents/BESTCASH/AMAZON/ENTREGAS_AMAZON/PROCESADAS"
SOURCE_ARG="$1"

if [[ -d "${SOURCE_ARG}" ]]; then
  SOURCE_DIR="$(cd "${SOURCE_ARG}" && pwd)"
  PERIOD_CODE="$(basename "${SOURCE_DIR}")"
else
  PERIOD_CODE="${SOURCE_ARG}"
  SOURCE_DIR="${DEFAULT_MANIFEST_BASE}/${PERIOD_CODE}"
fi

if [[ ! -d "${SOURCE_DIR}" ]]; then
  echo "Source directory not found: ${SOURCE_DIR}" >&2
  exit 1
fi

OUT_DIR="${2:-${REPO_ROOT}/outputs/amazon_entregas_${PERIOD_CODE}}"
DATA_JSON="${OUT_DIR}/report_data.json"
OUTPUT_XLSX="${OUT_DIR}/informe_entregas_amazon_${PERIOD_CODE}.xlsx"

NODE_BIN="${CODEX_NODE_BIN:-/Users/JoseManuel.Gilperez/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/bin/node}"
NODE_MODULES_DIR="${CODEX_NODE_MODULES_DIR:-/Users/JoseManuel.Gilperez/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules}"
PYTHON_BIN="${CODEX_PYTHON_BIN:-python3}"

if [[ ! -x "${NODE_BIN}" ]]; then
  echo "Node executable not found: ${NODE_BIN}" >&2
  echo "Set CODEX_NODE_BIN to the Node.js path from load_workspace_dependencies." >&2
  exit 1
fi

if [[ ! -d "${NODE_MODULES_DIR}" ]]; then
  echo "Node modules directory not found: ${NODE_MODULES_DIR}" >&2
  echo "Set CODEX_NODE_MODULES_DIR to the node_modules path from load_workspace_dependencies." >&2
  exit 1
fi

created_node_modules_link=0
if [[ ! -e "${REPO_ROOT}/node_modules" ]]; then
  ln -s "${NODE_MODULES_DIR}" "${REPO_ROOT}/node_modules"
  created_node_modules_link=1
fi

cleanup() {
  if [[ "${created_node_modules_link}" == "1" ]]; then
    unlink "${REPO_ROOT}/node_modules"
  fi
}
trap cleanup EXIT

mkdir -p "${OUT_DIR}"

"${PYTHON_BIN}" "${SCRIPT_DIR}/build_delivery_report_data.py" \
  --source-dir "${SOURCE_DIR}" \
  --output-json "${DATA_JSON}"

"${NODE_BIN}" "${SCRIPT_DIR}/build_delivery_report_workbook.mjs" \
  "${DATA_JSON}" \
  "${OUTPUT_XLSX}"

echo "Monthly Amazon delivery report created:"
echo "${OUTPUT_XLSX}"
