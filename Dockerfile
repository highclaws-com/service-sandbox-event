FROM python:3.14.9-slim-trixie

WORKDIR /app

RUN pip install --no-cache-dir pip==26.2.2 uv==0.13.5

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-cache
ENV PATH="/app/.venv/bin:${PATH}"

COPY main.py .

CMD ["python", "main.py"]
