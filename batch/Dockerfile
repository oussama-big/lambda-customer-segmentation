FROM apache/spark:3.5.1-python3

USER root
COPY requirements.txt /tmp/batch-requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/batch-requirements.txt
