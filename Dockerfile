FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked && mkdir /empty

# A static musl binary needs nothing else: no shell, no libc, no package manager.
FROM scratch
COPY --from=build /src/target/release/dashcam-server /dashcam-server
COPY --from=build --chown=1000:1000 /empty /data
USER 1000:1000
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --start-interval=2s \
    CMD ["/dashcam-server", "healthcheck"]
ENTRYPOINT ["/dashcam-server"]
