FROM apache/flink:1.18.1-scala_2.12

USER root

RUN apt-get update && apt-get install -y python3 python3-pip

COPY requirements.txt /tmp/

RUN pip3 install -r /tmp/requirements.txt

WORKDIR /opt/flink/job

COPY feature_job.py .

CMD ["python3", "feature_job.py"]