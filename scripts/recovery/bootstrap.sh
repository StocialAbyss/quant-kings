#!/bin/bash
set -euo pipefail
sudo dnf install -y amazon-ssm-agent python3-boto3
sudo systemctl enable --now amazon-ssm-agent
sudo python3 -m pip install --quiet numpy==1.26.4
python3 -c 'import numpy, boto3; print("NumPy", numpy.__version__)'
aws --version
