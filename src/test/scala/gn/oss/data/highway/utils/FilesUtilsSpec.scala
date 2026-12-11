package gn.oss.data.highway.utils

import gn.oss.data.highway.algebras.{HdfsFiles, LocalFiles}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import gn.oss.data.highway.helper.TestHelper
import org.scalactic.source.Position

import java.io.{BufferedWriter, File, FileWriter}
import org.scalatest.BeforeAndAfter
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.util.UUID

class FilesUtilsSpec extends AnyFlatSpec with Matchers with BeforeAndAfter with TestHelper {

  override protected def after(fun: => Any)(implicit pos: Position): Unit = {
    deleteFolderWithItsContent("/tmp/data-highway")
  }

  "FilesUtils.listFilesRecursively" should "list files recursively from path" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createDirectories(new File(srcPath + "/a").toPath)
    Files.createFile(new File(srcPath + "/a/file1.xlsx").toPath)
    Files.createFile(new File(srcPath + "/a/file2.xlsx").toPath)
    Files.createDirectories(new File(srcPath + "/c").toPath)
    Files.createFile(new File(srcPath + "/c/file5.xlsx").toPath)
    Files.createFile(new File(srcPath + "/c/file6.xlsx").toPath)
    Files.createDirectories(new File(srcPath + "/d").toPath)
    Files.createFile(new File(srcPath + "/d/file7.xlsx").toPath)
    Files.createFile(new File(srcPath + "/d/file9.xlsx").toPath)
    val result = localFiles.listFilesRecursively(new File(srcPath), "xlsx").unsafeRunSync()
    result should contain theSameElementsAs Seq(
      new File(srcPath + "/a/file1.xlsx"),
      new File(srcPath + "/a/file2.xlsx"),
      new File(srcPath + "/c/file5.xlsx"),
      new File(srcPath + "/c/file6.xlsx"),
      new File(srcPath + "/d/file7.xlsx"),
      new File(srcPath + "/d/file9.xlsx")
    )
  }

  "FilesUtils.listFiles" should "list files from folders" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createDirectories(new File(srcPath + "/a").toPath)
    Files.createFile(new File(srcPath + "/a/file1.xlsx").toPath)
    Files.createFile(new File(srcPath + "/a/file2.xlsx").toPath)
    Files.createDirectories(new File(srcPath + "/c").toPath)
    Files.createFile(new File(srcPath + "/c/file5.xlsx").toPath)
    Files.createFile(new File(srcPath + "/c/file6.xlsx").toPath)
    Files.createDirectories(new File(srcPath + "/d").toPath)
    Files.createFile(new File(srcPath + "/d/file7.xlsx").toPath)
    Files.createFile(new File(srcPath + "/d/file9.xlsx").toPath)
    val result = run(localFiles.listFiles(List(srcPath + "/a", srcPath + "/c", srcPath + "/d")))
    result.toOption.get should contain theSameElementsAs List(
      new File(srcPath + "/a/file1.xlsx"),
      new File(srcPath + "/a/file2.xlsx"),
      new File(srcPath + "/c/file5.xlsx"),
      new File(srcPath + "/c/file6.xlsx"),
      new File(srcPath + "/d/file7.xlsx"),
      new File(srcPath + "/d/file9.xlsx")
    )
  }

  "FilesUtils.listFiles" should "throw an exception" in {
    val result = run(localFiles.listFiles(List("")))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "FilesUtils.filterByExtension" should "valid file's extension againt the provided ones : 1st test" in {
    val bool = LocalFiles.filterByExtension("fkfj/ffkfj/fkfjkf/file.txt", "txt")
    bool shouldBe true
  }

  "FilesUtils.filterByExtension" should "valid file's extension againt the provided ones : 2nd test" in {
    val bool = LocalFiles.filterByExtension("fkfj/ffkfj/fkfjkf/file.txt", "txtt")
    bool shouldBe false
  }

  "FilesUtils.listNonEmptyFoldersRecursively" should "list folders recursively" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createDirectories(new File(srcPath + "/a").toPath)
    Files.createFile(new File(srcPath + "/a/file.txt").toPath)
    Files.createDirectories(new File(srcPath + "/a/b").toPath)
    Files.createFile(new File(srcPath + "/a/b/file.txt").toPath)
    Files.createDirectories(new File(srcPath + "/c").toPath)
    Files.createFile(new File(srcPath + "/c/file.txt").toPath)
    Files.createDirectories(new File(srcPath + "/d").toPath)
    Files.createFile(new File(srcPath + "/d/file.txt").toPath)
    Files.createDirectories(new File(srcPath + "/d/e").toPath)
    Files.createFile(new File(srcPath + "/d/e/file.txt").toPath)
    val result = run(localFiles.listNonEmptyFoldersRecursively(srcPath))
    result.toOption.get should contain theSameElementsAs List(
      srcPath + "/a",
      srcPath + "/c",
      srcPath + "/d",
      srcPath + "/a/b",
      srcPath + "/d/e"
    )
  }

  "FilesUtils.listNonEmptyFoldersRecursively" should "throw an exception" in {
    val result = run(localFiles.listNonEmptyFoldersRecursively(""))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "FilesUtils.reversePathSeparator" should "reverse path separator" in {
    val result = LocalFiles.reversePathSeparator("a\\b\\c")
    result shouldBe "a/b/c"
  }

  "FilesUtils.create" should "create a file" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    val result = run(localFiles.createFile(srcPath, "file.txt", "some content"))
    result.toOption.get shouldBe ()
    run(localFiles.getLines(srcPath + "/file.txt")).toOption.get.toList.head shouldBe "some content"
  }

  "FilesUtils.create" should "throw an exception" in {
    val result = run(localFiles.createFile("", "", "some content"))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "FilesUtils.movePathContent" should "move folder from source to destination" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    val destPath = s"/tmp/data-highway/processed-$time"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createFile(new File(srcPath + "/file.txt").toPath)
    val result = run(localFiles.movePathContent(srcPath, destPath))
    result.toOption.get.head shouldBe destPath
    run(localFiles.listFiles(List(destPath + "/dataset")))
      .toOption
      .get
      .head
      .getName shouldBe "file.txt"
  }

  "FilesUtils.movePathContent" should "move file from source to destination" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    val destPath = s"/tmp/data-highway/processed-$time"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createFile(new File(srcPath + "/file.txt").toPath)
    val result = run(localFiles.movePathContent(srcPath + "/file.txt", destPath))
    result.toOption.get.head shouldBe destPath
    run(localFiles.listFiles(List(destPath)))
      .toOption
      .get
      .head
      .getName shouldBe "file.txt"
  }

  "FilesUtils.movePathContent" should "throw an exception" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    val destPath = s"/tmp/data-highway/processed-$time"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createFile(new File(srcPath + "/file.txt").toPath)
    val result = run(localFiles.movePathContent(srcPath + "/non-existent", destPath + "/non-existent"))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "FilesUtils.cleanup" should "delete the path content" in {
    val uuid = UUID.randomUUID().toString
    val srcPath = s"/tmp/data-highway/input-$uuid/dataset"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createFile(new File(srcPath + s"/file-*$uuid.txt").toPath)
    run(localFiles.cleanup(srcPath))
    run(localFiles.listFiles(List(srcPath)))
      .toOption
      .get shouldBe List()
  }

  "FilesUtils.getJsonLines" should "get lines from file" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    Files.createDirectories(new File(srcPath).toPath)
    val fstream = new FileWriter(srcPath + s"/file-$time.txt", true)
    val out = new BufferedWriter(fstream)
    out.write("line1\nline2\nline3")
    out.close()
    val result = run(localFiles.getLines(srcPath + s"/file-$time.txt")).toOption.get.toList
    result shouldBe List("line1", "line2", "line3")
  }

  "FilesUtils.filterNonEmptyFolders" should "return non empty folders" in {
    val time = System.currentTimeMillis().toString
    val srcPath1 = s"/tmp/data-highway/input-$time/dataset1"
    val srcPath2 = s"/tmp/data-highway/input-$time/dataset2"
    val srcPath3 = s"/tmp/data-highway/input-$time/dataset3"
    Files.createDirectories(new File(srcPath1).toPath)
    Files.createFile(new File(srcPath1 + "/file.txt").toPath)
    Files.createDirectories(new File(srcPath2).toPath)
    Files.createDirectories(new File(srcPath3).toPath)
    Files.createFile(new File(srcPath3 + "/file.txt").toPath)

    val result = run(localFiles.filterNonEmptyFolders(List(srcPath1, srcPath2, srcPath3)))
    result.toOption.get shouldBe List(srcPath1, srcPath3)
  }

  "FilesUtils.filterNonEmptyFolders" should "throw an exception" in {
    val time = System.currentTimeMillis().toString
    val srcPath1 = s"/tmp/data-highway/input-$time/dataset1"
    val srcPath2 = s"/tmp/data-highway/input-$time/dataset2"
    val srcPath3 = s"/tmp/data-highway/input-$time/dataset3"

    val result = run(localFiles.filterNonEmptyFolders(List(srcPath1, srcPath2, srcPath3)))
    result.swap.toOption.get shouldBe a[Throwable]
  }

  "FilesUtils.getFileNameAndParentFolderFromPath" should "get filename and its parent" in {
    val time = System.currentTimeMillis().toString
    val srcPath = s"/tmp/data-highway/input-$time/dataset"
    Files.createDirectories(new File(srcPath).toPath)
    Files.createFile(new File(srcPath + "/file.txt").toPath)
    val result = LocalFiles.getFileNameAndParentFolderFromPath(srcPath + "/file.txt", "txt")
    result shouldBe "dataset/file"
  }
}
