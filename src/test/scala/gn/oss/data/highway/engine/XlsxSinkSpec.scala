package gn.oss.data.highway.engine

import gn.oss.data.highway.algebras.{HdfsFiles, LocalFiles}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.github.mrpowers.spark.fast.tests.DatasetComparer
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models.{AVRO, CSV, JSON, ORC, PARQUET, XLSX, XML}
import org.apache.spark.sql.SaveMode
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class XlsxSinkSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach with DatasetComparer with TestHelper {

  override def beforeEach(): Unit = {
    deleteFolderWithItsContent(xlsxFolder + "output")
  }

  "BasicSink.convert" should "convert csv to xlsx" in {
    fileConverter.convert(
      CSV(inferSchema = true, header = true, ";"),
      csvFolder + "input/mock-data-2",
      XLSX,
      xlsxFolder + "output/mock-data-2",
      SaveMode.Overwrite
    ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xlsxFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XLSX, xlsxFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert json to xlsx" in {
    fileConverter.convert(JSON, jsonFolder + "input/mock-data-2", XLSX, xlsxFolder + "output/mock-data-2", SaveMode.Overwrite).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xlsxFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XLSX, xlsxFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert parquet to xlsx" in {
    fileConverter.convert(
      PARQUET(None),
      parquetFolder + "input/mock-data-2",
      XLSX,
      xlsxFolder + "output/mock-data-2",
      SaveMode.Overwrite
    ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xlsxFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XLSX, xlsxFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert orc to xlsx" in {
    fileConverter.convert(ORC(None), orcFolder + "input/mock-data-2", XLSX, xlsxFolder + "output/mock-data-2", SaveMode.Overwrite).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xlsxFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XLSX, xlsxFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert avro to xlsx" in {
    fileConverter.convert(AVRO, avroFolder + "input/mock-data-2", XLSX, xlsxFolder + "output/mock-data-2", SaveMode.Overwrite).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xlsxFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XLSX, xlsxFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert xml to xlsx" in {
    fileConverter.convert(
      XML("persons", "person"),
      xmlFolder + "input/mock-data-2",
      XLSX,
      xlsxFolder + "output/mock-data-2",
      SaveMode.Overwrite
    ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xlsxFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XLSX, xlsxFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }
}
