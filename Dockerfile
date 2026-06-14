FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /workspace

COPY pyproject.toml ./
COPY agent ./agent

RUN pip install --no-cache-dir ".[raft]"

EXPOSE 8000 19001 50051

CMD ["python", "-m", "agent.core.service"]
