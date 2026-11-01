#!/bin/bash
# Use as a bootstrap action on every node of a fresh reference EMR cluster.
set -euo pipefail
sudo dnf install -y amazon-ssm-agent python3-boto3
sudo systemctl enable --now amazon-ssm-agent
sudo python3 -m pip install --quiet numpy==1.26.4
python3 -c 'import numpy; print("NumPy", numpy.__version__)'
