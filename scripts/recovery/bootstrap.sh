#!/bin/bash
set -euo pipefail
sudo dnf install -y amazon-ssm-agent python3-boto3
sudo systemctl enable --now amazon-ssm-agent
sudo python3 -m pip install --quiet numpy==1.26.4 pandas==2.2.3
sudo /usr/bin/python3 -m pip install --quiet --ignore-installed python-dateutil==2.9.0.post0 six==1.17.0
/usr/bin/python3 -c 'import numpy, pandas, boto3, dateutil; print("NumPy", numpy.__version__, "pandas", pandas.__version__)'
aws --version
