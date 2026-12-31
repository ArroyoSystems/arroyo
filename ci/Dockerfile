# The tools that the CI jobs need. The build context is the root of the repo. The CI service adds its own
# scripts to this image when it's deployed: see https://github.com/ArroyoSystems/arroyo-oss-ci.
#
# Packages follow the builder stage of docker/Dockerfile, plus the services that the tests need.
# RUST_VERSION has to match rust-toolchain.toml, which ci/build.sh checks. Until an image with a new
# version is deployed, jobs still work, but download the toolchain.
ARG RUST_VERSION=1.99.1
FROM rust:${RUST_VERSION}-slim-trixie

ARG NEXTEST_VERSION=0.9.154
ARG REFINERY_VERSION=0.8.16
ARG KAFKA_VERSION=4.3.1
ARG PNPM_VERSION=12.8.1

RUN apt-get update && \
    apt-get -y install --no-install-recommends \
      ca-certificates curl wget git gnupg sudo bash unzip procps psmisc netcat-openbsd \
      build-essential cmake clang pkg-config libssl-dev openssl libcurl4-openssl-dev libsasl2-dev \
      postgresql postgresql-client mosquitto openjdk-21-jre-headless && \
    rm -rf /var/lib/apt/lists/*

RUN rustup component add clippy rustfmt

# Built from source because the released binaries need OpenSSL 1.1
RUN cargo install --locked --root /usr/local --no-default-features --features postgresql \
      refinery_cli --version ${REFINERY_VERSION} && \
    rm -rf /usr/local/cargo/registry

RUN mkdir -p /etc/apt/keyrings && \
    curl -fsSL https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key | gpg --dearmor -o /etc/apt/keyrings/nodesource.gpg && \
    echo "deb [signed-by=/etc/apt/keyrings/nodesource.gpg] https://deb.nodesource.com/node_24.x nodistro main" \
      > /etc/apt/sources.list.d/nodesource.list && \
    apt-get update && apt-get install -y nodejs && rm -rf /var/lib/apt/lists/* && \
    npm install -g pnpm@${PNPM_VERSION}

# Python 3.12, mold and protoc
WORKDIR /tmp/deps
COPY docker/install_deps.sh .
RUN sh ./install_deps.sh && rm -rf /tmp/deps

RUN curl -fsSL "https://get.nexte.st/${NEXTEST_VERSION}/linux" | tar xz -C /usr/local/cargo/bin && \
    mkdir /opt/kafka && \
    curl -fsSL "https://www.apache.org/dyn/closer.lua/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz?action=download" \
      | tar xz --strip-components=1 -C /opt/kafka

# As in docker/Dockerfile, to link against the Python in /usr/local
ENV LIBRARY_PATH=/usr/local/lib \
    RUSTFLAGS="-L native=/usr/local/lib -Clink-arg=-Wl,-rpath,/usr/local/lib"
ENV KAFKA_HOME=/opt/kafka \
    CARGO_NET_GIT_FETCH_WITH_CLI=true CARGO_TERM_COLOR=never CARGO_TERM_PROGRESS_WHEN=never
