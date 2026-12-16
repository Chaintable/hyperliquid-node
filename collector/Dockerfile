FROM python:3.12-slim

ARG USERNAME=hluser
ARG USER_UID=10000
ARG USER_GID=$USER_UID

RUN groupadd --gid $USER_GID $USERNAME \
    && useradd --uid $USER_UID --gid $USER_GID -m $USERNAME \
    && mkdir -p /app /var/lib/hl-collector/checkpoints \
    && chown -R $USERNAME:$USERNAME /app /var/lib/hl-collector

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . /app/collector

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

USER $USERNAME

EXPOSE 9108

CMD ["python", "-m", "collector.main"]
