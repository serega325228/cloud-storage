# syntax=docker/dockerfile:1
FROM debian:trixie-slim AS cli-amd64
ADD --checksum=sha256:8dbfb66c12add2d623fba2e02a2416038d5bc23b5d482604df73e1c56b37b089 https://github.com/xberg-io/xberg/releases/download/v1.5.5/xberg-cli-x86_64-unknown-linux-gnu.tar.gz /cli.tgz

FROM debian:trixie-slim AS cli-arm64
ADD --checksum=sha256:6d13bdc86fd9f0dc73b907e3ec0ed0c5ef4decc3884b6f43c9961bd27d20128c https://github.com/xberg-io/xberg/releases/download/v1.5.5/xberg-cli-aarch64-unknown-linux-gnu.tar.gz /cli.tgz

FROM cli-${TARGETARCH} AS extractor
RUN mkdir /cli && tar -xzf /cli.tgz --strip-components=1 -C /cli

FROM rust:1.99-slim-trixie AS build
WORKDIR /work/cloud-storage
COPY --from=fileloft /Cargo.toml /work/fileloft/Cargo.toml
COPY --from=fileloft /crates/ /work/fileloft/crates/
COPY Cargo.toml Cargo.lock build.rs ./
COPY migrations/ migrations/
COPY src/ src/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/cloud-storage/target \
    cargo build --locked --release --jobs 4 && cp target/release/cloud-storage /app

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates libstdc++6 libgomp1 tesseract-ocr-eng util-linux \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -m 0700 -o 10001 -g 10001 /data
COPY --from=extractor /cli/*.so* /usr/local/lib/
COPY --from=extractor /cli/xberg /usr/local/bin/xberg
COPY --from=extractor /cli/LICENSE /cli/THIRD_PARTY_LICENSES.md /usr/local/share/doc/xberg/
RUN ldconfig
COPY --from=build /app /usr/local/bin/cloud-storage
ENV STORAGE_ROOT=/data BIND_ADDR=0.0.0.0:3000
USER 10001:10001
EXPOSE 3000
ENTRYPOINT ["cloud-storage"]
