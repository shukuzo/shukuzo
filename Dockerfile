FROM gcr.io/distroless/cc-debian13:nonroot
COPY target/release/shukuzo /usr/local/bin/shukuzo
ENV XDG_DATA_HOME=/data
WORKDIR /data
VOLUME /data
ENTRYPOINT ["shukuzo"]
