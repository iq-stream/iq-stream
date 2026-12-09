# Soketi scaled out, as its documentation describes for more than one process, on the CPUs of one
# machine: a Soketi process per CPU, sharing port 6001, with its Redis adapter relaying events
# between them through Redis on localhost. Built on Soketi's official image.
ARG SOKETI_IMAGE=quay.io/soketi/soketi:1.6-16-debian
FROM ${SOKETI_IMAGE}

# Debian 11's security archive no longer has the Redis packages its index lists; bullseye main does.
RUN sed -i '/security/d' /etc/apt/sources.list \
 && apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends redis-server \
 && rm -rf /var/lib/apt/lists/*

COPY --chmod=755 scaled.sh /usr/local/bin/soketi-scaled
ENTRYPOINT ["/usr/local/bin/soketi-scaled"]
