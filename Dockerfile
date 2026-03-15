FROM apache/airflow:2.8.0

# Switch to root for any system-level installs
USER root

# Switch back to airflow user (required by Airflow security policy)
USER airflow

# Copy and install extra Python requirements into the container
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
