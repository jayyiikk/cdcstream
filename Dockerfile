FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[kafka]"

EXPOSE 8050
CMD ["cdcstream", "serve", "--host", "0.0.0.0", "--port", "8050"]
