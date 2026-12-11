package gn.oss.data.highway.models

import pureconfig.ConfigReader
import pureconfig.error.CannotConvert

sealed trait LogLevel {
  val value: String
}

object LogLevel {
  private val levels = List(INFO, WARN, ERROR)

  /** `log-level = warn`; the older `log-level = { type = warn }` is still read. */
  implicit val reader: ConfigReader[LogLevel] = {
    val level = ConfigReader[String].emap(name =>
      levels
        .find(_.value.equalsIgnoreCase(name))
        .toRight(CannotConvert(name, "LogLevel", "expected one of info, warn, error"))
    )
    level.orElse(ConfigReader.forProduct1[LogLevel, LogLevel]("type")(identity)(using level))
  }
}

case object INFO extends LogLevel {
  override val value: String = "INFO"
}

case object WARN extends LogLevel {
  override val value: String = "WARN"
}

case object ERROR extends LogLevel {
  override val value: String = "ERROR"
}
