# CI

These are Arroyo's CI jobs, which run in containers on Cloudflare. The service that runs them, and
reports the results to GitHub as checks, is in
[arroyo-oss-ci](https://github.com/ArroyoSystems/arroyo-oss-ci). Releases, Docker images and Semgrep
still run in GitHub Actions.

- **`jobs.toml`** defines the jobs, and how they depend on each other.
- **`*.sh`** are the jobs, apart from `lib.sh`, which they share.
- **`Dockerfile`** is the image with the tools that they need.

The jobs and scripts are used as they are in the commit being tested, so a pull request can change
them. The image, and the list of hosts that jobs can connect to, only change when the CI service is
deployed. A dependency from a new host, or from a GitHub repo outside of ArroyoSystems, has to be
allowed in `src/egress.ts` there.

## Running them by hand

The scripts work in any checkout, if what they need is installed. Run `ci/build.sh` before
`ci/unit.sh` or `ci/integ.sh`; it leaves its output in `target/ci`.
