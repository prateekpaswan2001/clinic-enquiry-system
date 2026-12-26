FROM python:3.12-slim
WORKDIR /app
COPY app ./app
COPY run.py ./run.py
ENV PORT=8080 CLINIC_DB=/tmp/clinic_demo.db
EXPOSE 8080
CMD ["python3", "run.py"]
