# syntax=docker/dockerfile:1
FROM rust:1.99-slim-trixie AS build
WORKDIR /work/cloud-storage
COPY --from=fileloft /Cargo.toml /work/fileloft/Cargo.toml
COPY --from=fileloft /crates/ /work/fileloft/crates/
COPY Cargo.toml Cargo.lock ./
COPY migrations/ migrations/
COPY src/ src/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/cloud-storage/target \
    cargo build --locked --release --jobs 4 && cp target/release/cloud-storage /app

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates poppler-utils tesseract-ocr tesseract-ocr-eng util-linux \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -m 0700 -o 10001 -g 10001 /data
COPY --from=build /app /usr/local/bin/cloud-storage
ENV STORAGE_ROOT=/data BIND_ADDR=0.0.0.0:3000
USER 10001:10001
EXPOSE 3000
ENTRYPOINT ["cloud-storage"]
