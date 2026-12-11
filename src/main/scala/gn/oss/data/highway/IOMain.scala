package gn.oss.data.highway

import cats.effect.{ExitCode, IO, IOApp}
import com.comcast.ip4s.*
import gn.oss.data.highway.configs.AppConfig
import gn.oss.data.highway.controllers.ConversionController
import gn.oss.data.highway.utils.Constants.banner
import org.apache.log4j.BasicConfigurator
import org.http4s.ember.server.EmberServerBuilder
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import scala.concurrent.duration.Duration

/** The REST server: the application, run with IO. */
object IOMain extends IOApp {

  override def run(args: List[String]): IO[ExitCode] = {
    given Logger[IO] = Slf4jLogger.getLogger[IO]
    val server = for {
      config <- AppConfig.load[IO].toResource
      dispatcher <- DataHighway.resource[IO](config)
      server <- EmberServerBuilder
        .default[IO]
        .withHost(host"localhost")
        .withPort(port"5555")
        .withHttpApp(new ConversionController[IO](dispatcher.apply).httpRequests)
        // Conversions run inside the request: don't cut long ones (asynchronous jobs are P1-5).
        .withIdleTimeout(Duration.Inf)
        .build
    } yield server
    IO.blocking(BasicConfigurator.configure()) >> IO.println(banner.mkString("\n")) >>
      server.useForever.as(ExitCode.Success)
  }
}
