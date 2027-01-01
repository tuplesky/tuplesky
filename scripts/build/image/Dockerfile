# A release's container image (task-d206): the programs of its archives, and
# beneath them glibc, libgcc and the CA certificates. No shell, no package
# manager, and not root.
#
# The context is a directory for each architecture, as image.sh lays it out.
# Nothing runs here, so one machine makes the image for both.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
ARG TARGETARCH
COPY ${TARGETARCH}/bin/ /usr/local/bin/
COPY ${TARGETARCH}/doc/ /usr/share/doc/tuplesky/
# Owned by the image's user, and so is a new volume mounted here.
COPY --chown=65532:65532 state/ /var/lib/tuplesky/
WORKDIR /var/lib/tuplesky
# A voter has nothing to do before it ends, and handles no signal. As a container's
# first process it would not end on SIGTERM, but wait to be killed for 10 s or more.
STOPSIGNAL SIGKILL
ENTRYPOINT ["/usr/local/bin/coordd"]
