package gn.oss.data.highway.utils

import gn.oss.data.highway.algebras.{HdfsFiles, LocalFiles}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import gn.oss.data.highway.helper.TestHelper
import org.scalactic.source.Position
import org.scalatest.BeforeAndAfter
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class HdfsUtilsSpec extends AnyFlatSpec with Matchers with BeforeAndAfter with TestHelper {

  override protected def after(fun: => Any)(implicit pos: Position): Unit = {
    deleteFolderWithItsContent(hdfsEntity.hdfsUri + "/tmp/data-highway")
  }

  "HdfsUtils.save" should "save a file" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/files/file.txt", "some content"))
    val files =
      hdfsFiles.listFiles(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/files").unsafeRunSync()
    files.head shouldBe hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/files/file.txt"
  }

  "HdfsUtils.save" should "throw an exception" in {
    val result = run(hdfsFiles.save("", "some content"))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "HdfsUtils.mkdir" should "create a folder" in {
    val time = System.currentTimeMillis().toString
    val result = run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/files"))
    result.toOption.get shouldBe true
  }

  "HdfsUtils.mkdir" should "throw an exception" in {
    val result = run(HdfsFiles.make[IO](null, hdfsEntity.hdfsUri).mkdir("some content"))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "HdfsUtils.move" should "move files" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file2.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed"))
    val result = run(hdfsFiles.move(s"/tmp/data-highway/$time/input/dataset", s"/tmp/data-highway/$time/processed"))
    val files = hdfsFiles.listFiles(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset").unsafeRunSync()
    result.toOption.get shouldBe true
    files should contain theSameElementsAs List(
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset/file.json",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset/file2.json"
    )
  }

  "HdfsUtils.move" should "throw an exception" in {
    val result = run(HdfsFiles.make[IO](null, hdfsEntity.hdfsUri).move("", ""))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "HdfsUtils.cleanup" should "cleanup a folder" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file2.json",
        "{\"some-key\":\"some value\"}"))
    val result =
      run(hdfsFiles.cleanup(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input"))
    val files = hdfsFiles.listFiles(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input").unsafeRunSync()
    result.toOption.get shouldBe true
    files shouldBe List()
  }

  "HdfsUtils.cleanup" should "throw an exception" in {
    val result = run(HdfsFiles.make[IO](null, hdfsEntity.hdfsUri).cleanup(""))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "HdfsUtils.listFolders" should "list sub-folders inside parent folder" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/output"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/pending"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/rejected"))

    val result = run(hdfsFiles.listFolders(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time"))
    result.toOption.get should contain theSameElementsAs List(
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/output",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/pending",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/rejected"
    )
  }

  "HdfsUtils.listFolders" should "throw an exception" in {
    val result = run(HdfsFiles.make[IO](null, hdfsEntity.hdfsUri).listFolders(""))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "HdfsUtils.listFiles" should "list files inside a folder" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file2.json",
        "{\"some-key\":\"some value\"}"))
    val result = hdfsFiles.listFiles(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset").unsafeRunSync()
    result should contain theSameElementsAs List(
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file.json",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file2.json"
    )
  }

  "HdfsUtils.movePathContent" should "move files from a path to another" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset/file2.json",
        "{\"some-key\":\"some value\"}"))

    val result = run(hdfsFiles.movePathContent(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset",
        hdfsEntity.hdfsUri + s"/tmp/data-highway/$time"))
    result.toOption.get should contain theSameElementsAs List(
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset/file.json",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset/file2.json"
    )

    val files = hdfsFiles.listFiles(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset").unsafeRunSync()
    files should contain theSameElementsAs List(
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset/file.json",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/processed/dataset/file2.json"
    )
  }

  "HdfsUtils.movePathContent" should "throw an exception" in {
    val result = run(HdfsFiles.make[IO](null, hdfsEntity.hdfsUri).movePathContent("", ""))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "HdfsUtils.getPathWithoutUriPrefix" should "get the path without the URI prefix 'hdfs://host:port'" in {
    val result = HdfsFiles.withoutUriPrefix("hdfs://localhost:36537/tmp/data-highway-564578894565/input/dataset")
    result shouldBe "/tmp/data-highway-564578894565/input/dataset"
  }

  "HdfsUtils.filterNonEmptyFolders" should "filter non-empty folders" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset1/file.json",
        "{\"some-key\":\"some value\"}"))

    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset2/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset3"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset4"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset5"))

    val folders = List(
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset1",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset2",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset3",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset4",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset5"
    )
    val result = run(hdfsFiles.filterNonEmptyFolders(folders))
    result.toOption.get should contain theSameElementsAs List(
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset1",
      hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset2"
    )
  }

  "HdfsUtils.filterNonEmptyFolders" should "throw an exception" in {
    val result = run(HdfsFiles.make[IO](null, hdfsEntity.hdfsUri).filterNonEmptyFolders(List("")))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "HdfsUtils.listFilesRecursively" should "list files recursively from a path" in {
    val time = System.currentTimeMillis().toString
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset1/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset1/file2.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.save(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset2/file.json",
        "{\"some-key\":\"some value\"}"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset3"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset4"))
    run(hdfsFiles.mkdir(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input/dataset5"))

    val result = hdfsFiles.listFilesRecursively(hdfsEntity.hdfsUri + s"/tmp/data-highway/$time/input").unsafeRunSync()
    result should contain theSameElementsAs List(
      s"${hdfsEntity.hdfsUri}/tmp/data-highway/$time/input/dataset1/file.json",
      s"${hdfsEntity.hdfsUri}/tmp/data-highway/$time/input/dataset1/file2.json",
      s"${hdfsEntity.hdfsUri}/tmp/data-highway/$time/input/dataset2/file.json"
    )
  }
}
