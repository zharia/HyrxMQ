# HyrxMQ — standalone AMQP 0-9-1 broker container.
#
# Build: docker build -t hyrxmq .
# Run:   HYRXMQ_USERS='user:strong-password' docker run --name hyrxmq -e HYRXMQ_USERS -p 5673:5672 -v hyrxmq-data:/var/lib/hyrxmq hyrxmq
#
# The container runs the dedicated network listener, not the web demo
# executable. Persistent Rust WAL storage is enabled by default.

FROM ubuntu:22.04 AS build

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
        curl gcc g++ clang ca-certificates git xz-utils build-essential && \
    rm -rf /var/lib/apt/lists/*

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain 1.85.0
ENV PATH="/root/.cargo/bin:/root/.pixi/bin:${PATH}"
RUN curl -fsSL https://pixi.sh/install.sh | bash

WORKDIR /app
COPY pixi.toml pixi.lock* ./
COPY src/ src/
COPY rust/ rust/
COPY scripts/mojo_rust_link.sh scripts/mojo_rust_link.sh
COPY vendor/ vendor/
COPY vendor/libcut_preload.so /usr/local/lib/libcut_preload.so

RUN mkdir -p build && pixi install && \
    clang -O2 -c src/hyrxmq/shutdown_shim.c -o build/shutdown_shim.o && \
    pixi run bash scripts/mojo_rust_link.sh build -I src -I vendor/flare \
      -Xlinker build/shutdown_shim.o src/hyrxmq/main_listen.mojo -o build/hyrxmq-listen

RUN set -eux; \
    mkdir -p /runtime-libs; \
    cp /app/.pixi/envs/default/lib/libKGENCompilerRTShared.so /runtime-libs/; \
    cp /app/.pixi/envs/default/lib/libMSupportGlobals.so /runtime-libs/; \
    cp /app/.pixi/envs/default/lib/libAsyncRTRuntimeGlobals.so /runtime-libs/; \
    cp /app/.pixi/envs/default/lib/libstdc++.so.6 /runtime-libs/; \
    cp /app/.pixi/envs/default/lib/libgcc_s.so.1 /runtime-libs/; \
    cp /app/.pixi/envs/default/lib/libcrypto.so.3 /runtime-libs/; \
    if [ -f /app/.pixi/envs/default/lib/libssl.so.3 ]; then \
      cp /app/.pixi/envs/default/lib/libssl.so.3 /runtime-libs/; \
    fi; \
    cp /usr/local/lib/libcut_preload.so /runtime-libs/

FROM ubuntu:22.04 AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
      libgomp1 ca-certificates bash && \
    rm -rf /var/lib/apt/lists/*

RUN groupadd -r hyrx && useradd -r -g hyrx -d /app -s /sbin/nologin hyrx && \
    mkdir -p /var/lib/hyrxmq && chown -R hyrx:hyrx /var/lib/hyrxmq

WORKDIR /app
COPY --from=build /app/build/hyrxmq-listen /app/build/hyrxmq-listen
COPY --from=build /runtime-libs/ /usr/local/lib/
COPY --from=build /app/vendor/libflare_tls.so /app/build/libflare_tls.so

RUN ldconfig /usr/local/lib /app/build

EXPOSE 5672
VOLUME ["/var/lib/hyrxmq"]

ENV HYRXMQ_HOST=0.0.0.0
ENV HYRXMQ_PORT=5672
ENV HYRXMQ_STORAGE_MODE=rust-wal
ENV HYRXMQ_REQUIRE_EXPLICIT_AUTH=true
ENV HYRXMQ_STORAGE_PATH=/var/lib/hyrxmq
ENV HYRXMQ_CHECKPOINT_RECORDS=10000
ENV LD_LIBRARY_PATH=/usr/local/lib:/app/build

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD bash -c '</dev/tcp/127.0.0.1/5672' || exit 1

USER hyrx
CMD ["/app/build/hyrxmq-listen"]
