FROM rust:1.90-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --release -p minikv-cli

FROM debian:bookworm-slim
RUN useradd -m -u 10001 minikv
WORKDIR /var/lib/minikv
COPY --from=builder /app/target/release/minikv /usr/local/bin/minikv
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh \
    && mkdir -p /var/lib/minikv/data \
    && chown -R minikv:minikv /var/lib/minikv
USER minikv
EXPOSE 6380
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 CMD minikv ping >/dev/null 2>&1 || exit 1
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["server", "--data", "/var/lib/minikv/data", "--bind", "127.0.0.1:6380"]
