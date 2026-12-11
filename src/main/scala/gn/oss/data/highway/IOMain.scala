package gn.oss.data.highway

import cats.effect.{ExitCode, IO, IOApp}
import com.comcast.ip4s._
import gn.oss.data.highway.controllers.ConversionController
import gn.oss.data.highway.utils.Constants.banner
import org.apache.log4j.BasicConfigurator
import org.http4s.ember.server.EmberServerBuilder

import scala.concurrent.duration.Duration

object IOMain extends IOApp {

  override def run(args: List[String]): IO[ExitCode] = {
    BasicConfigurator.configure()
    IO.println(banner.mkString("\n")) >>
      EmberServerBuilder
        .default[IO]
        .withHost(host"localhost")
        .withPort(port"5555")
        .withHttpApp(ConversionController.httpRequests)
        // Conversions run inside the request: don't cut long ones (asynchronous jobs are P1-5).
        .withIdleTimeout(Duration.Inf)
        .build
        .useForever
        .as(ExitCode.Success)
  }
}
