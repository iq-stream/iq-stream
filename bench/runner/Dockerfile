# The benchmark's command, bench/run.js, with the Docker CLI it drives. bench/run.sh runs it in this
# image, with the repository and the Docker socket mounted, so the benchmark needs nothing but
# Docker on the machine. The same base image as the load generator: one pull serves both.
FROM node:26-alpine

RUN apk add --no-cache docker-cli docker-cli-compose docker-cli-buildx
