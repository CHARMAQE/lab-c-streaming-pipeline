FROM apache/spark:3.5.1

USER root

# Install Python and pip
RUN apt-get update && apt-get install -y python3 python3-pip

# Install PySpark 3.5.1
RUN pip3 install pyspark==3.5.1

# Workspace for apps
RUN mkdir -p /opt/spark-apps
WORKDIR /opt/spark-apps

# Stay as root (it avoids permission issues)
