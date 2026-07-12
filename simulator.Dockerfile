FROM python:3.11-slim

WORKDIR /simulator

COPY simulation.py .
RUN pip install paho-mqtt==1.6.1

CMD ["python", "simulation.py"]
