#!/bin/bash
# EMR bootstrap action for the combined pipeline; runs on every node of a fresh reference cluster.
# Upload to s3://<bucket>/scripts/pipeline/bootstrap.sh and add it as the cluster's bootstrap action.
#
# The notebook tools (nbclient/ipykernel) need a newer python-dateutil than Amazon Linux ships, and
# installing them into the system Python replaces the RPM's dateutil and breaks the AWS CLI. They
# therefore go into an isolated virtual environment, /opt/qk-nb, that can still see system packages
# (boto3, numpy); matplotlib there draws the Task 4 charts. Only numpy is installed into the system Python, which Spark ML needs.
set -euo pipefail
sudo dnf install -y amazon-ssm-agent python3-boto3
sudo systemctl enable --now amazon-ssm-agent
sudo python3 -m pip install --quiet numpy==1.26.4
sudo python3 -m venv --system-site-packages /opt/qk-nb
sudo /opt/qk-nb/bin/pip install --quiet nbformat==5.10.4 nbclient==0.10.0 ipykernel==6.29.5 matplotlib==3.9.2
aws --version
/opt/qk-nb/bin/python -c 'import boto3, numpy, nbclient, matplotlib; print("numpy", numpy.__version__, "nbclient", nbclient.__version__, "matplotlib", matplotlib.__version__)'
