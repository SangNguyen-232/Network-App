FROM python:3.13-slim-bookworm

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY apps/ apps/
COPY daemon/ daemon/
COPY config/proxy.conf config/
COPY start_proxy.py start_sampleapp.py ./
COPY tests/ tests/
RUN mkdir db && chown nobody:nogroup db

USER nobody
RUN python -m unittest discover -s tests -v

COPY www/ www/
COPY static/ static/
EXPOSE 8080
CMD ["python", "start_proxy.py", "--server-ip", "0.0.0.0", "--server-port", "8080"]
