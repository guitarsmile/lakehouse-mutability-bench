FROM nginx:1.27.5-alpine@sha256:65645c7bb6a0661892a8b03b89d0743208a18dd2f3f17a54ef4b76fb8e2f2a10

RUN apk add --no-cache iproute2 curl \
    && mkdir -p /var/log/s3-proxy /var/cache/nginx

COPY proxy/nginx.conf /etc/nginx/nginx.conf
COPY proxy/netem.sh /usr/local/bin/netem.sh
RUN chmod +x /usr/local/bin/netem.sh
