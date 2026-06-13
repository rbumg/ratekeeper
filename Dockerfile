# syntax=docker/dockerfile:1

# ---- Build stage -----------------------------------------------------------
FROM rust:1.83-slim-bookworm AS build
WORKDIR /app

# Cache dependency compilation by building against the manifests first, with a
# stub source, before copying the real source in.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && echo 'fn main() {}' > src/main.rs \
    && echo '' > src/lib.rs \
    && cargo build --release \
    && rm -rf src

COPY src ./src
# Touch sources so cargo rebuilds them rather than reusing the stub objects.
RUN find src -name '*.rs' -exec touch {} + \
    && cargo build --release \
    && strip target/release/ratekeeper

# ---- Runtime stage ---------------------------------------------------------
FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home ratekeeper

COPY --from=build /app/target/release/ratekeeper /usr/local/bin/ratekeeper

USER 10001
EXPOSE 8080
ENV RATEKEEPER_BIND=0.0.0.0:8080
ENTRYPOINT ["/usr/local/bin/ratekeeper"]
