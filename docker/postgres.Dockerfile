FROM postgres:17-alpine@sha256:cc4e2396139bef278ab10859a6c70354cdf388d845381a01ca0aadce12f104c0

RUN apk add --no-cache iproute2
COPY proxy/netem-pg.sh /usr/local/bin/netem-pg.sh
RUN chmod +x /usr/local/bin/netem-pg.sh
