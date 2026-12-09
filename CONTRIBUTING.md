# Contributing

## Contributor License Agreement (CLA)

By contributing to this project (e.g., submitting a Pull Request), you agree to the following terms:

1.  **Copyright Assignment**: You hereby assign to Inspector S.R.L. ("Project Owner") all right, title, and interest in and to your contribution, including all copyright and intellectual property rights.
2.  **Grant of Rights**: If for any reason the assignment in section 1 is ineffective, you hereby grant to Inspector S.R.L. a perpetual, irrevocable, exclusive, worldwide, royalty-free license to use, reproduce, modify, display, perform, sublicense, and distribute your contribution.
3.  **Originality**: You represent that the code you are contributing is your original creation and that you have the right to assign or grant these rights to Inspector S.R.L.

## Releasing

A version tag publishes the server's Docker image, built from the [`Dockerfile`](Dockerfile), to `ghcr.io/neuron-core/iq-stream`. Its name is set in [`ci.yml`](.github/workflows/ci.yml) and [`scan.yml`](.github/workflows/scan.yml), not taken from the repository's name, so renaming the repository does not change it.

The tag is the version in `Cargo.toml`, with or without a `v` (`1.0.1` and `v1.0.1` both work): the binary and its SBOM carry that version, so a tag that names another one fails before anything is pushed. Set `version` in `Cargo.toml`, run `cargo check` so that `Cargo.lock` follows, regenerate [`THIRD-PARTY-NOTICES`](#third-party-notices), and commit the three. Then tag that commit and push the tag, or create a GitHub release, which creates its tag:

```bash
git tag 1.0.1
git push origin 1.0.1
```

CI runs on the tag like on any push. Once every check passes (format, lint, tests, minimum Rust version, advisories, and the image's boot check and scan on amd64 and arm64), it builds the image for `linux/amd64` and `linux/arm64`, each on a runner of that platform, with an SBOM and a provenance record attached, and runs the boot check on each before pushing it. No emulator runs: the arm64 image is built and booted on arm64 hardware, as Graviton servers run it, and the `Docker image (arm64)` check runs the same boot check and scan on arm64 at every push, so an image only arm64 breaks shows up before a release. Each image is pushed by its digest alone, and a third job joins the two in one multi-platform index, also pushed by its digest alone. A separate job signs it, and only then does a last job check the signature against `cosign.pub`, as users do, and add the tags listed in the [README](README.md#docker), so every tag users can pull is signed. If a check or signing fails, no tag moves. When the cause is outside the commit (a runner or registry failure, a missing or wrong secret, or a vulnerability whose fix has since reached Debian's packages, which every build takes), fix it and re-run the failed jobs: a re-run reuses the other platform's image from the first attempt, or builds both again with "Re-run all jobs". The exception is a tag job that finds no signature matching `cosign.pub`: the image was signed with another key, and re-running the tag job alone checks the same signature again. Once the secret holds the key that matches the tagged commit's `cosign.pub`, re-run the sign job, which runs the tag job again after it; if it is `cosign.pub` that is wrong or missing, commit the right one and tag a new version. When the fix is a change to the code, the `Dockerfile` or the workflow, tag a new version on a commit that has it, since a re-run repeats the tagged commit's own workflow. If one platform's job fails, the other's image may already be in GHCR, untagged and unsigned: nobody can pull it by a tag, and it can be deleted from the package's versions. A pre-release such as `1.0.1-rc.1` publishes only `1.0.1-rc.1`. The arm64 runners are GitHub's standard ones (`ubuntu-24.04-arm`).

The signing key never reaches the jobs that build and push, which run Docker's actions: a runner holds every secret its job names, where any step could read it. Only the job that checks the key exists and the job that signs name it, and they run nothing but cosign. Both run in the `release` environment, which holds the key, accepts only version tags and waits for its reviewer's approval, so a release asks for two approvals. Every action in the jobs that build, publish and sign the image is pinned to a commit, since a version tag can be moved to other code. Dependabot proposes new versions every week and keeps the version comment next to each pin up to date. It leaves alone the cosign version the sign and tag jobs install (`cosign-release`): when it bumps cosign's installer, read the installer's release notes and move that version on purpose.

### Signing key

CI signs each release with a cosign key kept in the secrets of the `release` environment. Without it, a version tag fails before anything is pushed. Create the key once, with [cosign](https://github.com/sigstore/cosign) installed and the GitHub CLI logged in as an admin of this repository, in a folder that only you can read and that is kept in memory, so the private key never touches the disk:

```bash
cd "$(mktemp -d /dev/shm/cosign-XXXXXX)"
cosign generate-key-pair
gh secret set COSIGN_PRIVATE_KEY --env release --repo neuron-core/iq-stream < cosign.key
gh secret set COSIGN_PASSWORD --env release --repo neuron-core/iq-stream
rm cosign.key
```

`cosign generate-key-pair` asks for a password twice and writes `cosign.key` and `cosign.pub`, and the second `gh secret set` asks for the same password once more: a typo there shows up only when the sign job fails. Move `cosign.pub` to the root of this clone, delete the folder, and commit `cosign.pub`: users verify releases against it, and the release checks each signature against it before tagging.

The private key exists only in the secret. Each signature is also recorded in Sigstore's public transparency log. The key carries no identity, so the entry names neither this repository nor the workflow.

To replace the key, for example because it leaked, run the commands again and commit the new `cosign.pub`. Releases signed before then verify only against the old key.

### Third-party notices

The image carries `THIRD-PARTY-NOTICES` next to `LICENSE`: the license of every crate the binary is built from, read from `Cargo.lock`, since those licenses ask each copy to carry them. Regenerate it in every release commit with [cargo-about](https://github.com/EmbarkStudios/cargo-about), set up by [`about.toml`](about.toml) and [`about.hbs`](about.hbs). It fails on a license `about.toml` does not accept:

```bash
cargo install cargo-about --locked --version 0.9.3 --features cli
cargo about generate --locked --fail about.hbs -o THIRD-PARTY-NOTICES
```
