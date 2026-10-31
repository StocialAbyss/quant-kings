#!/bin/bash
set -euo pipefail
sudo dnf install -y amazon-ssm-agent python3-boto3
sudo systemctl enable --now amazon-ssm-agent
