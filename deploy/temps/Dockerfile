# Temps wrapper layer for moondotlab/bifrost.
# Copies /etc/bifrost/config.json into $APP_DIR/config.json at startup and rewrites
# client.bifrost_url (https://dwoqmoxxxx.zeabur.app) to the per-instance $BIFROST_URL,
# so bifrost-1 and bifrost-2 keep distinct URLs.
ARG BASE_IMAGE=bifrost-base:local
FROM ${BASE_IMAGE}
USER 0
COPY config.json /etc/bifrost/config.json
COPY entrypoint-temps.sh /entrypoint-temps.sh
RUN chmod 755 /entrypoint-temps.sh && chmod 644 /etc/bifrost/config.json && chown -R 1000:0 /etc/bifrost
USER 1000
ENTRYPOINT ["/entrypoint-temps.sh"]
CMD ["/app/main"]
