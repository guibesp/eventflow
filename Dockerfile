FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY pyproject.toml ./
COPY constraints.txt ./
COPY src ./src
COPY schemas ./schemas
RUN python -m pip install --no-cache-dir -c constraints.txt . \
    && useradd --create-home --uid 10001 eventflow \
    && mkdir /workspace && chown eventflow:eventflow /workspace
USER eventflow
ENTRYPOINT ["eventflow"]
CMD ["demo", "--workspace", "/workspace/demo"]
