FROM golang:1.26 AS builder

COPY . /src
WORKDIR /src

RUN GOPROXY=https://goproxy.cn make build

FROM debian:stable-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
		ca-certificates \
		netbase \
		&& rm -rf /var/lib/apt/lists/ \
		&& apt-get autoremove -y && apt-get autoclean -y

COPY --from=builder /src/bin /app

WORKDIR /app

EXPOSE 8000
EXPOSE 9000

# Mount your config directory here (config.yaml + optional credentials.yaml).
VOLUME /data/conf

# In the mounted config, listen on 0.0.0.0 and set data.database.source to
# ./data/suika.db and recorder.record_root to ./recordings (relative to
# WORKDIR), then mount volumes at /app/data and /app/recordings.
# The API has no authentication: publish the ports only to trusted networks.
CMD ["./suika", "-conf", "/data/conf"]
