# Data Highway's REST API on a Java 21 JRE (Spark 4 needs Java 17+).
FROM eclipse-temurin:21-jre

ARG DATA_HIGHWAY_VERSION=0.8
# The jar: the GitHub release of DATA_HIGHWAY_VERSION by default. To use a jar you built (`sbt assembly`), copy it
# next to this Dockerfile and build with `--build-arg JAR=data-highway-<version>.jar`.
ARG JAR=https://github.com/ghazi-naceur/data-highway/releases/download/v${DATA_HIGHWAY_VERSION}/data-highway-${DATA_HIGHWAY_VERSION}.jar
ADD ${JAR} /app/jar/data-highway.jar

# The JDK internals Spark opens on Java 17+ (`sparkJavaOptions` in build.sbt).
ENV JAVA_TOOL_OPTIONS="-XX:+IgnoreUnrecognizedVMOptions --add-modules=jdk.incubator.vector --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED -Djdk.reflect.useDirectMethodHandle=false -Dio.netty.tryReflectionSetAccessible=true"

WORKDIR /app
EXPOSE 5555

# Mount application.conf and logback.xml at /app/config, and the data at /app/data. The -D options must come before
# the class name: after it, Java passes them to the app as arguments and the files are ignored.
ENTRYPOINT ["java", "-Dconfig.file=/app/config/application.conf", "-Dlogback.configurationFile=/app/config/logback.xml", "-cp", "/app/jar/data-highway.jar", "gn.oss.data.highway.IOMain"]
