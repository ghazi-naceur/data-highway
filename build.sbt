name := "data-highway"

version := "0.7" // 0.7: new REST JSON format (see README "Request format")

// Spark 4 runs on Java 17 or 21 (.sdkmanrc pins 21, the version CI uses).
// Fail at load with a clear message instead of an obscure Spark or sbt error later.
Global / onLoad := (Global / onLoad).value.andThen { state =>
  val major = sys.props("java.specification.version").stripPrefix("1.").toInt
  if (major < 17)
    sys.error(s"data-highway needs JDK 17+ (Spark 4), but sbt runs on Java $major. Use `sdk env` or set JAVA_HOME / `sbt -java-home`.")
  state
}

scalaVersion := "2.13.18" // must not be older than the scala-library some dependencies pull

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
val catsEffectVersion = "2.5.5" // cats-effect 3 / http4s 0.23 is a separate step (P2-1)
val scalatestVersion = "3.2.20"
val pureconfigVersion = "0.17.12"
val monixVersion = "3.4.1"
val circeVersion = "0.13.0" // the circe line http4s 0.21 is built against
val http4sVersion = "0.21.34"
val sparkVersion = "4.0.5"
val sparkExcelVersion = "4.0.0_0.31.2"
val sparkFastTestsVersion = "3.0.2"
val cassandraDriverVersion = "4.19.4"
val kafkaVersion = "3.9.1" // the kafka-clients version Spark 4.0.5 is built against
val elastic4sVersion = "7.17.4"
val postgresVersion = "42.7.15"
val hadoopVersion = "3.4.1" // the Hadoop version Spark 4.0.5 is built against
val jacksonVersion = "2.18.6" // Spark 4.0.5's Jackson; other libraries must not pull a different one
val logbackVersion = "1.5.18"
val scalaLoggingVersion = "3.9.6"

libraryDependencies ++= Seq(
  "com.github.pureconfig" %% "pureconfig" % pureconfigVersion,
  "org.scalatest" %% "scalatest" % scalatestVersion % Test,
  "org.typelevel" %% "cats-core" % catsVersion,
  "org.typelevel" %% "cats-effect" % catsEffectVersion,
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql" % sparkVersion, // XML is built in since Spark 4.0 (spark-xml is gone)
  "org.apache.spark" %% "spark-hive" % sparkVersion,
  "org.apache.spark" %% "spark-avro" % sparkVersion,
  "org.apache.spark" %% "spark-streaming" % sparkVersion,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  // The default spark-excel jar is a fat jar bundling Scala 2.13.16, commons and log4j, which shadow the real ones
  // in the assembly (NoSuchMethodError at runtime). The "thin" jar has only its own classes; its POM brings the rest.
  "dev.mauch" %% "spark-excel" % sparkExcelVersion classifier "thin",
  // No Spark connector supports Cassandra on Spark 4: the plain Java driver is used instead.
  "org.apache.cassandra" % "java-driver-core" % cassandraDriverVersion,
  "com.github.mrpowers" %% "spark-fast-tests" % sparkFastTestsVersion % Test,
  // Hadoop comes from Spark as the shaded hadoop-client-api / hadoop-client-runtime jars, which Spark's
  // own code expects (its XML writer uses the shaded Woodstox). Don't add unshaded Hadoop jars next to them.
  "org.apache.hadoop" % "hadoop-client-minicluster" % hadoopVersion % Test, // the shaded mini cluster
  "org.testcontainers" % "testcontainers" % "2.0.5" % Test, // a real Cassandra for CassandraStoreSpec
  "org.apache.kafka" %% "kafka" % kafkaVersion,
  "org.apache.kafka" %% "kafka-streams-scala" % kafkaVersion,
  "io.github.embeddedkafka" %% "embedded-kafka" % kafkaVersion % Test,
  "ch.qos.logback" % "logback-classic" % logbackVersion,
  "com.typesafe.scala-logging" %% "scala-logging" % scalaLoggingVersion,
  "org.http4s" %% "http4s-dsl" % http4sVersion,
  "org.http4s" %% "http4s-blaze-server" % http4sVersion,
  "org.http4s" %% "http4s-blaze-client" % http4sVersion,
  "org.http4s" %% "http4s-circe" % http4sVersion,
  "io.circe" %% "circe-generic" % circeVersion,
  "io.circe" %% "circe-parser" % circeVersion % Test,
  "io.monix" %% "monix" % monixVersion,
  "com.sksamuel.elastic4s" %% "elastic4s-client-esjava" % elastic4sVersion,
  "org.postgresql" % "postgresql" % postgresVersion
)

// Logging goes through logback: drop the log4j / reload4j SLF4J bindings that Spark and Hadoop bring.
excludeDependencies ++= Seq(
  ExclusionRule("org.apache.logging.log4j", "log4j-slf4j2-impl"),
  ExclusionRule("org.apache.logging.log4j", "log4j-slf4j-impl"),
  ExclusionRule("org.slf4j", "slf4j-log4j12"),
  ExclusionRule("org.slf4j", "slf4j-reload4j")
)

dependencyOverrides ++= Seq(
  "com.fasterxml.jackson.core" % "jackson-core" % jacksonVersion,
  "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,
  "com.fasterxml.jackson.core" % "jackson-annotations" % jacksonVersion,
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonVersion
)

// Spark on Java 17+ needs these JDK internals opened (the list spark-submit adds,
// from org.apache.spark.launcher.JavaModuleOptions). Tests and `run` fork a JVM with them;
// the Docker/Kubernetes start commands pass the same list through JAVA_TOOL_OPTIONS.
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

// -Ymacro-annotations replaces the macro paradise plugin; partial unification is on by default in 2.13.
scalacOptions += "-Ymacro-annotations"
Test / parallelExecution := false
