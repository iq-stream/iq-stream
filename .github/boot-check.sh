# shellcheck shell=bash
# Sourced by the Docker image's boot checks in workflows/ci.yml, which the build jobs run again on
# the image they push. Each image is built and booted on a runner of its own platform, the arm64 one
# on arm64 hardware, so no emulator runs and a failure is the image's.

# boot_check CONTAINER CHECK runs the function CHECK, which starts the container CONTAINER and checks
# it, up to the first command that fails. On a failure the container's log is printed and the step
# fails.
boot_check() {
    local container=$1 check=$2 status
    set +e
    (
        set -e
        "$check"
    )
    status=$?
    set -e
    if [ "$status" -ne 0 ]; then
        echo "The check failed with exit code $status. The log of $container:"
        docker logs "$container" 2>&1 || true
    fi
    return "$status"
}
