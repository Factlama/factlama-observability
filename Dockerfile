# OBS-12/G9 Docker MVP. One image, two processes selected by `command:` in
# docker-compose.yml (collector ingress / query API) -- same rationale as
# factlama-reliability's single-image-multiple-processes Dockerfile.
#
# `[dev,sdk]`: `[dev]` for the same reason as factlama-reliability (fastapi/
# uvicorn only declared there, a named pre-existing packaging gap); `[sdk]`
# so this image can also run `examples/verify_and_correlate.py` as the
# compose stack's seed/smoke-test driver (OBS-13's own sample app) without
# a fourth image just to hold httpx/opentelemetry-proto.
FROM python:3.12-slim

WORKDIR /app

COPY . .

RUN pip install --no-cache-dir -e ".[dev,sdk]"

EXPOSE 8000

CMD ["uvicorn", "collector.ingress.app:app", "--host", "0.0.0.0", "--port", "8000"]
