#!/bin/bash
# EMR bootstrap action for the combined pipeline; runs on every node of a fresh reference cluster.
# Upload to s3://<bucket>/scripts/pipeline/bootstrap.sh and add it as the cluster's bootstrap action.
set -euo pipefail
sudo dnf install -y amazon-ssm-agent python3-boto3
sudo systemctl enable --now amazon-ssm-agent
sudo python3 -m pip install --quiet numpy==1.26.4
# Notebook execution tools are only needed where the notebook runs (the primary node), but are small.
sudo python3 -m pip install --quiet nbformat==5.10.4 nbclient==0.10.0 ipykernel==6.29.5
python3 -c 'import numpy, nbformat, nbclient; print("numpy", numpy.__version__, "nbclient", nbclient.__version__)'
