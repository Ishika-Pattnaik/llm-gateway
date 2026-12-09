FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY fake_provider/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY fake_provider /app/fake_provider

EXPOSE 8001

CMD ["uvicorn", "fake_provider.main:app", "--host", "0.0.0.0", "--port", "8001"]
