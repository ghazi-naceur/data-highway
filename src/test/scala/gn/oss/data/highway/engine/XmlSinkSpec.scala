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

class XmlSinkSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach with DatasetComparer with TestHelper {

  override def beforeEach(): Unit = {
    deleteFolderWithItsContent(xmlFolder + "output")
  }

  "BasicSink.convert" should "convert csv to xml" in {
    fileConverter.convert(
      CSV(inferSchema = true, header = true, ";"),
      csvFolder + "input/mock-data-2",
      XML("persons", "person"),
      xmlFolder + "output/mock-data-2",
      SaveMode.Overwrite
    ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xmlFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XML("persons", "person"), xmlFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert json to xml" in {
    fileConverter.convert(
        JSON,
        jsonFolder + "input/mock-data-2",
        XML("persons", "person"),
        xmlFolder + "output/mock-data-2",
        SaveMode.Overwrite
      ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xmlFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XML("persons", "person"), xmlFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert parquet to xml" in {
    fileConverter.convert(
      PARQUET(None),
      parquetFolder + "input/mock-data-2",
      XML("persons", "person"),
      xmlFolder + "output/mock-data-2",
      SaveMode.Overwrite
    ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xmlFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XML("persons", "person"), xmlFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert orc to xml" in {
    fileConverter.convert(
        ORC(None),
        orcFolder + "input/mock-data-2",
        XML("persons", "person"),
        xmlFolder + "output/mock-data-2",
        SaveMode.Overwrite
      ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xmlFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XML("persons", "person"), xmlFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert avro to xml" in {
    fileConverter.convert(
        AVRO,
        avroFolder + "input/mock-data-2",
        XML("persons", "person"),
        xmlFolder + "output/mock-data-2",
        SaveMode.Overwrite
      ).unsafeRunSync()
    val filename =
      run(localFiles.listFiles(List(xmlFolder + "output/mock-data-2")))
        .toOption
        .get
        .filterNot(_.getName.startsWith("."))
        .head
        .getName
    val actual =
      run(frames.load(XML("persons", "person"), xmlFolder + s"output/mock-data-2/$filename"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected, ignoreNullable = true)
  }

  "BasicSink.convert" should "convert xlsx to parquet" in {
    fileConverter.convert(
      XLSX,
      xlsxFolder + "input/folder1/mock-xlsx-data-13.xlsx",
      XML("persons", "person"),
      xmlFolder + "output/folder1/mock-xlsx-data-13",
      SaveMode.Overwrite
    ).unsafeRunSync()
    val actual =
      run(frames.load(XML("persons", "person"), xmlFolder + "output/folder1/mock-xlsx-data-13"))
        .toOption
        .get
        .orderBy("id")
        .select("id", "first_name", "last_name", "email", "gender", "ip_address")

    assertSmallDatasetEquality(actual, expected2, ignoreNullable = true)
  }
}
