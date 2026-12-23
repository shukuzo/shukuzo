FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
ARG VERSION=0.1.0
LABEL org.opencontainers.image.title="shukuzo" \
      org.opencontainers.image.description="Bittensor full node with verified history, JSON-RPC, and Arrow Flight SQL" \
      org.opencontainers.image.source="https://github.com/shukuzo/node" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"
COPY target/release/shukuzo /usr/local/bin/shukuzo
ENV XDG_DATA_HOME=/data
WORKDIR /data
VOLUME /data
ENTRYPOINT ["shukuzo"]
