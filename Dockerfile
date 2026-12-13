# IQ-Stream: the server's single binary on Google's distroless image, which holds glibc, the CA
# certificates that Redis over TLS checks servers against and a few libraries the server does not
# load, but no shell and no package manager. Both stages are Debian 13, so the binary runs on the
# glibc it was built against.

FROM rust:1.100-trixie AS build
# cargo-auditable records the crates the binary is built from inside the binary, where the image's
# SBOM and vulnerability scans read them: without it, they would see only the base image's packages.
RUN cargo install cargo-auditable --locked --version 0.7.8
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo auditable build --release --locked
# The folder a server with ACME_DOMAIN keeps its certificate in. The image below has no shell to
# make it with, so it takes this one.
RUN mkdir /var/lib/iq-stream

# Not pinned to a digest: Google rebuilds the image as Debian fixes its packages, so every build,
# and so every patch release, carries those fixes.
FROM gcr.io/distroless/cc-debian13:nonroot
# The server looks for .env in its working directory. The image's own, /home/nonroot, is closed to
# other users, so a container run under another uid (OpenShift, Kubernetes' runAsUser) would stop.
WORKDIR /app
COPY --from=build /src/target/release/iq-stream /usr/local/bin/iq-stream
# The licenses ask every copy of the server, and of the crates it is built from, to carry them.
COPY LICENSE THIRD-PARTY-NOTICES /usr/share/doc/iq-stream/
# The image's nonroot user (uid 65532) runs the server: it only needs to read the binary, owned by
# root, and the files you mount, such as a certificate. It writes in one folder, where it keeps the
# certificate it gets with ACME_DOMAIN: the folder is its own, and so is a new volume mounted there.
COPY --from=build --chown=65532:65532 /var/lib/iq-stream /var/lib/iq-stream
EXPOSE 8080
# On SIGTERM the server drains for up to SHUTDOWN_GRACE_MS (30 s by default), longer than Docker's
# 10 s stop timeout, so stop the container with `docker stop -t 35` or `stop_grace_period: 35s`.
ENTRYPOINT ["/usr/local/bin/iq-stream"]
