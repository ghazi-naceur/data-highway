name := "data-highway"

version := "0.8" // 0.8: Scala 3, cats-effect 3 / http4s 0.23, Kafka 3.9.2, PostgreSQL 15+, JDK 21 Docker images

// Spark 4 runs on Java 17 or 21 (.sdkmanrc pins 21, the version CI uses).
// Fail at load with a clear message instead of an obscure Spark or sbt error later.
Global / onLoad := (Global / onLoad).value.andThen { state =>
  val major = sys.props("java.specification.version").stripPrefix("1.").toInt
  if (major < 17)
    sys.error(s"data-highway needs JDK 17+ (Spark 4), but sbt runs on Java $major. Use `sdk env` or set JAVA_HOME / `sbt -java-home`.")
  state
}

// Not 3.8 or later: from 3.8 the standard library is compiled by Scala 3 and lacks the Scala 2 signatures that
// Spark's runtime reflection (scala-reflect 2.13: sessions, encoders, UDFs) reads, so Spark fails to start
// ("class Array does not have a member apply"). Move up once Spark supports it.
scalaVersion := "3.7.4"

// Libraries with no Scala 3 build (Spark and its plugins) are used through their Scala 2.13 jars:
// Scala 3 can call Scala 2.13 code. Spark doesn't officially support Scala 3, so the tests are what vouch for it.
def scala213(module: ModuleID): ModuleID = module.cross(CrossVersion.for3Use2_13)

// Every dependency resolves from Maven Central. The former Bintray (shut down in 2021)
// and plain-HTTP Typesafe resolvers are gone: current sbt refuses HTTP sources.

lazy val root = (project in file("."))
  .enablePlugins(BuildInfoPlugin)
  .settings(
    buildInfoKeys := Seq[BuildInfoKey](name, version, scalaVersion, sbtVersion),
    buildInfoPackage := "gn.oss.data.highway.build.info"
  )

assembly / assemblyJarName := s"${name.value}-${version.value}.jar"

assembly / test := {}

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", xs @ _*) =>
    MergeStrategy.concat // To add Spark data sources : org.apache.spark.sql.sources.DataSourceRegister
  // See : https://stackoverflow.com/questions/62232209/classnotfoundexception-caused-by-java-lang-classnotfoundexception-csv-default
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case _                             => MergeStrategy.first
}

val catsVersion = "2.13.0"
val catsEffectVersion = "3.7.1"
val scalatestVersion = "3.2.20"
val pureconfigVersion = "0.17.12"
val circeVersion = "0.14.17"
val http4sVersion = "0.23.39"
val sparkVersion = "4.0.5"
val sparkExcelVersion = "4.0.0_0.31.2"
val sparkFastTestsVersion = "3.0.2"
val cassandraDriverVersion = "4.19.4"
// The last 3.9 release (Spark 4.0.5 is built on 3.9.1; Spark 4.2 and 4.3 on 3.9.2). Not Kafka 4: it removed
// AdminClient methods Spark's Kafka connector calls (DescribeTopicsResult.all()), so every Spark read from Kafka
// fails with NoSuchMethodError. Move up when a Spark release builds on Kafka 4; KafkaExtractorSpec checks it.
// Kafka 3.9 clients also work with Kafka 4 brokers.
val kafkaVersion = "3.9.2"
val elastic4sVersion = "8.11.5"
val postgresVersion = "42.7.15" // the JDBC driver; PostgresSpec runs it against PostgreSQL 15 and 19
val hadoopVersion = "3.4.1" // the Hadoop version Spark 4.0.5 is built against
val jacksonVersion = "2.18.6" // Spark 4.0.5's Jackson; other libraries must not pull a different one
val logbackVersion = "1.5.18"

libraryDependencies ++= Seq(
  "com.github.pureconfig" %% "pureconfig-core" % pureconfigVersion,
  "com.github.pureconfig" %% "pureconfig-generic-scala3" % pureconfigVersion, // `derives ConfigReader`
  "org.scalatest" %% "scalatest" % scalatestVersion % Test,
  "org.typelevel" %% "cats-core" % catsVersion,
  "org.typelevel" %% "cats-effect" % catsEffectVersion,
  scala213("org.apache.spark" %% "spark-core" % sparkVersion),
  scala213("org.apache.spark" %% "spark-sql" % sparkVersion), // XML is built in since Spark 4.0 (spark-xml is gone)
  scala213("org.apache.spark" %% "spark-hive" % sparkVersion),
  scala213("org.apache.spark" %% "spark-avro" % sparkVersion),
  scala213("org.apache.spark" %% "spark-streaming" % sparkVersion),
  scala213("org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion),
  // The default spark-excel jar is a fat jar bundling Scala 2.13.16, commons and log4j, which shadow the real ones
  // in the assembly (NoSuchMethodError at runtime). The "thin" jar has only its own classes; its POM brings the rest.
  scala213("dev.mauch" %% "spark-excel" % sparkExcelVersion classifier "thin"),
  // No Spark connector supports Cassandra on Spark 4: the plain Java driver is used instead.
  "org.apache.cassandra" % "java-driver-core" % cassandraDriverVersion,
  scala213("com.github.mrpowers" %% "spark-fast-tests" % sparkFastTestsVersion % Test),
  // Hadoop comes from Spark as the shaded hadoop-client-api / hadoop-client-runtime jars, which Spark's
  // own code expects (its XML writer uses the shaded Woodstox). Don't add unshaded Hadoop jars next to them.
  "org.apache.hadoop" % "hadoop-client-minicluster" % hadoopVersion % Test, // the shaded mini cluster
  // Real servers in Docker for the tests: Cassandra, Elasticsearch, PostgreSQL, Kafka, HDFS.
  "org.testcontainers" % "testcontainers" % "2.0.5" % Test,
  "org.testcontainers" % "testcontainers-kafka" % "2.0.5" % Test, // a KRaft broker with working advertised listeners
  // The app needs only the clients, not the broker (`kafka`). Kafka Streams is used through its Java API:
  // the Scala wrapper (kafka-streams-scala) is deprecated since Kafka 4.3.
  "org.apache.kafka" % "kafka-clients" % kafkaVersion,
  "org.apache.kafka" % "kafka-streams" % kafkaVersion,
  scala213("io.github.embeddedkafka" %% "embedded-kafka" % kafkaVersion % Test), // its Scala 3 builds are for Kafka 4
  "ch.qos.logback" % "logback-classic" % logbackVersion,
  "org.typelevel" %% "log4cats-slf4j" % "2.8.0", // logging as an effect: Logger[F]
  "org.http4s" %% "http4s-dsl" % http4sVersion,
  "org.http4s" %% "http4s-ember-server" % http4sVersion,
  "org.http4s" %% "http4s-circe" % http4sVersion,
  "io.circe" %% "circe-generic" % circeVersion,
  "io.circe" %% "circe-jawn" % circeVersion, // parses the route in Dispatcher.main (http4s-circe brings it too)
  "io.circe" %% "circe-parser" % circeVersion % Test,
  "com.sksamuel.elastic4s" %% "elastic4s-client-esjava" % elastic4sVersion,
  "org.postgresql" % "postgresql" % postgresVersion
)

// Logging goes through logback: drop the log4j / reload4j SLF4J bindings that Spark and Hadoop bring.
excludeDependencies ++= Seq(
  ExclusionRule("org.apache.logging.log4j", "log4j-slf4j2-impl"),
  ExclusionRule("org.apache.logging.log4j", "log4j-slf4j-impl"),
  ExclusionRule("org.slf4j", "slf4j-log4j12"),
  ExclusionRule("org.slf4j", "slf4j-reload4j"),
  // A module may be on the classpath once, as either its Scala 2.13 or its Scala 3 build. Spark (2.13) needs the
  // 2.13 Jackson module and scala-xml.
  ExclusionRule("com.fasterxml.jackson.module", "jackson-module-scala_3"),
  ExclusionRule("org.scala-lang.modules", "scala-xml_3")
)

dependencyOverrides ++= Seq(
  "com.fasterxml.jackson.core" % "jackson-core" % jacksonVersion,
  "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,
  "com.fasterxml.jackson.core" % "jackson-annotations" % jacksonVersion,
  "com.fasterxml.jackson.module" % "jackson-module-scala_2.13" % jacksonVersion // the one Spark uses
)

// Spark on Java 17+ needs these JDK internals opened (the list spark-submit adds,
// from org.apache.spark.launcher.JavaModuleOptions). Tests and `run` fork a JVM with them;
// the release start.sh (scripts/release/start.sh) and the Docker images (docker/rest/*/Dockerfile, through
// JAVA_TOOL_OPTIONS) repeat the list: keep them in step.
val sparkJavaOptions = Seq(
  "-XX:+IgnoreUnrecognizedVMOptions",
  "--add-modules=jdk.incubator.vector",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false",
  "-Dio.netty.tryReflectionSetAccessible=true"
)

Test / fork := true
// Tests bind Spark's driver to loopback: otherwise it advertises the machine's network address,
// and a network change during a run (Wi-Fi, VPN) makes tasks time out fetching classes from the driver.
Test / javaOptions ++= sparkJavaOptions ++ Seq(
  "-Xmx2g",
  "-Dspark.driver.host=127.0.0.1",
  "-Dspark.driver.bindAddress=127.0.0.1"
)
run / fork := true
run / javaOptions ++= sparkJavaOptions

scalacOptions ++= Seq("-deprecation", "-feature")
Test / parallelExecution := false
