FROM python:3.13-slim

WORKDIR /app

COPY pyproject.toml .
RUN pip install --no-cache-dir . && rm -rf /root/.cache

COPY . .
RUN pip install --no-cache-dir -e .

EXPOSE 8000

CMD ["aichan"]
