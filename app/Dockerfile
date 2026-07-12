FROM python:3.11

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

RUN mkdir -p /app/static
ADD https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js /app/static/chart.umd.min.js
ADD https://cdn.jsdelivr.net/npm/vis-network@9.1.9/standalone/umd/vis-network.min.js /app/static/vis-network.min.js

CMD ["python", "app.py"]
