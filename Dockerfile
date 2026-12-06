FROM apache/spark:3.5.1

USER root

# Set project working directory
WORKDIR /app

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt

ENV TZ=Africa/Cairo
# Add PostgreSQL JDBC driver
COPY postgresql-42.7.3.jar /opt/spark/jars/

# Create logs directory
RUN mkdir -p /app/logs

USER spark