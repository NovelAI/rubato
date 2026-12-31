# Builds the rubato binary on Debian and runs it on distroless/cc (glibc).
# SQLite and zstd are compiled from source by their crates; no protoc is needed
# because the generated gRPC code is committed.
FROM rust:1.99-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p rubato && cp target/release/rubato /rubato

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /rubato /rubato
EXPOSE 3200 4317
ENTRYPOINT ["/rubato", "--data", "/data"]
