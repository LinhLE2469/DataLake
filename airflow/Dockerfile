FROM apache/airflow:2.10.3-python3.11

COPY airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# common/ is also bind-mounted at runtime (see docker-compose.yml) so local
# edits are picked up without a rebuild; baking it in too keeps the image
# self-contained if it's ever run without the compose volumes.
COPY common /opt/airflow/common
