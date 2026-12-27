FROM gcr.io/distroless/base-nossl-debian13:nonroot

ARG TARGETPLATFORM
COPY $TARGETPLATFORM/derpctl /app/derpctl
ENV HOME=/home/nonroot
ENTRYPOINT ["/app/derpctl"]
