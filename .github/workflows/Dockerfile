ARG CASSANDRA_VERSION="4.1"

FROM cassandra:${CASSANDRA_VERSION}

# Increase batch size limits.
RUN sed -i \
   -e 's/^batch_size_warn_threshold:.*/batch_size_warn_threshold: 1MiB/' \
   -e 's/^batch_size_fail_threshold:.*/batch_size_fail_threshold: 2MiB/' \
   /etc/cassandra/cassandra.yaml
