#!/usr/bin/env bash
# Create ~/casegen/venv on the VM with the pipeline's Python dependencies.
set -euo pipefail
cd "$(dirname "$0")"
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv >/dev/null
python3 -m venv ~/casegen/venv
~/casegen/venv/bin/pip install -q --upgrade pip
~/casegen/venv/bin/pip install -q -r requirements.txt
~/casegen/venv/bin/python -c "import orjson, zstandard, pyarrow, pandas; print('pipeline venv ok: pyarrow', pyarrow.__version__, 'pandas', pandas.__version__)"
