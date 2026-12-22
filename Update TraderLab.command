#!/bin/bash
set -e
cd -- "$(dirname -- "$0")"
git pull --ff-only origin main
if [ -x .venv/bin/python ]; then .venv/bin/python launch.py --dependencies-only; fi
git log -1 --oneline
printf '%s\n' 'Updated. Close the running TraderLab window, then use Start TraderLab.command again.'
