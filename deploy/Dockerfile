FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 zigpool \
    && useradd --uid 10001 --gid zigpool --home-dir /data --shell /usr/sbin/nologin zigpool \
    && mkdir /data \
    && chown zigpool:zigpool /data
COPY --chmod=0755 zig-out/linux/bin/zig-solopool /usr/local/bin/zig-solopool
USER zigpool
WORKDIR /data
STOPSIGNAL SIGTERM
EXPOSE 3333 7152
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD curl -fsS http://127.0.0.1:7152/readyz || exit 1
ENTRYPOINT ["/usr/local/bin/zig-solopool"]
CMD ["--config", "/etc/zig-solopool/config.json"]
