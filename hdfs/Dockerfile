FROM maven:3.9.9-eclipse-temurin-11 AS java-build
WORKDIR /build
COPY kafka-sink/pom.xml ./pom.xml
RUN mvn -B dependency:go-offline
COPY kafka-sink/src ./src
RUN mvn -B package dependency:copy-dependencies -DincludeScope=runtime

FROM apache/hadoop:3.4.1@sha256:69ffa97339aff768c4e6120c3fb27aa04c121402b1c8158408a5fb5be586a30e
USER root
RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data /state /opt/project/lib /opt/project/scripts /opt/project/tests \
 && chown -R hadoop:users /hadoop /state /opt/project
COPY --chown=hadoop:users config/core-site.xml config/hdfs-site.xml /opt/hadoop/etc/hadoop/
COPY --chown=hadoop:users scripts/ /opt/project/scripts/
COPY --chown=hadoop:users tests/ /opt/project/tests/
COPY --from=java-build /build/target/kafka-bronze-sink-1.0.0.jar /opt/project/kafka-sink.jar
COPY --from=java-build /build/target/dependency/ /opt/project/lib/
RUN find /opt/project -name '*.sh' -exec sed -i 's/\r$//' {} + \
 && chmod +x /opt/project/scripts/*.sh /opt/project/tests/*.sh
ENV PATH="/opt/project/scripts:/opt/project/tests:/opt/hadoop/bin:${PATH}" \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_USER_NAME=hadoop \
    HADOOP_HEAPSIZE_MAX=256
USER hadoop
ENTRYPOINT ["/opt/project/scripts/entrypoint.sh"]
CMD ["client", "bash"]
