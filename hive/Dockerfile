FROM eclipse-temurin:11-jre

ENV HADOOP_VERSION=3.3.6
ENV HIVE_VERSION=3.1.2
ENV POSTGRES_CONNECTOR_VERSION=42.7.3

# Install required packages
# netcat-openbsd thay vì netcat (netcat là virtual package không install được trực tiếp)
RUN apt-get update && \
    apt-get install -y wget netcat-openbsd procps gettext-base && \
    rm -rf /var/lib/apt/lists/*

# Download and extract Hadoop
RUN wget https://downloads.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz && \
    tar -xzf hadoop-${HADOOP_VERSION}.tar.gz && \
    mv hadoop-${HADOOP_VERSION} /opt/hadoop && \
    rm hadoop-${HADOOP_VERSION}.tar.gz && \
    rm -f /opt/hadoop/share/hadoop/common/lib/slf4j-reload4j-*.jar

# Download and extract Hive
RUN wget https://archive.apache.org/dist/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz && \
    tar -xzf apache-hive-${HIVE_VERSION}-bin.tar.gz && \
    mv apache-hive-${HIVE_VERSION}-bin /opt/hive && \
    rm apache-hive-${HIVE_VERSION}-bin.tar.gz

# Download JARs cần thiết vào Hive lib
RUN mkdir -p /opt/hive/lib && \
    wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.1/hadoop-aws-3.3.1.jar -P /opt/hive/lib/ && \
    wget https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.901/aws-java-sdk-bundle-1.11.901.jar -P /opt/hive/lib/ && \
    wget https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_CONNECTOR_VERSION}/postgresql-${POSTGRES_CONNECTOR_VERSION}.jar -P /opt/hive/lib/

ENV HADOOP_HOME=/opt/hadoop
ENV HIVE_HOME=/opt/hive
ENV PATH=$PATH:${HADOOP_HOME}/bin:${HIVE_HOME}/bin
ENV HADOOP_USER_CLASSPATH_FIRST=true
ENV HIVE_USER_CLASSPATH_FIRST=true

RUN mkdir -p /opt/hive/conf
COPY hive-site.xml /opt/hive/conf/hive-site.xml
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

EXPOSE 9083

ENTRYPOINT ["/entrypoint.sh"]