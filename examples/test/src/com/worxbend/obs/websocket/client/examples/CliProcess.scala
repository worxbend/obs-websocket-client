package com.worxbend.obs.websocket.client.examples

import java.io.{ByteArrayOutputStream, File}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

/** Helpers for testing example CLIs: child-JVM exit status checks and in-process console capture. */
object CliProcess:
  private val ExitBudgetSeconds    = 15L
  private val CleanupBudgetSeconds = 5L

  /** Evaluate `body` while capturing `scala.Console` stdout and stderr as UTF-8.
    *
    * Console capture mutates global streams; safe because MUnit runs tests sequentially by default. Do not enable
    * parallel test execution for suites using this helper.
    */
  def captureConsole[A](body: => A): (A, String, String) =
    val out    = new ByteArrayOutputStream
    val err    = new ByteArrayOutputStream
    val result = Console.withOut(out):
      Console.withErr(err):
        body
    (result, out.toString(UTF_8), err.toString(UTF_8))

  /** Run `mainClass` with `args` and return its exit status and combined stdout/stderr. */
  def runMain(mainClass: String, args: String*): (Int, String) =
    val output     = Files.createTempFile("obs-cli-exit", ".log")
    val executable = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    try
      val command = Vector(executable, "-cp", runtimeClasspath, mainClass) ++ args
      val process = new ProcessBuilder(command*)
        .redirectErrorStream(true)
        .redirectOutput(output.toFile)
        .start()
      try
        if !process.waitFor(ExitBudgetSeconds, TimeUnit.SECONDS) then
          throw new AssertionError("CLI process did not terminate within its test budget")
        (process.exitValue(), Files.readString(output))
      finally
        val _ = process.destroyForcibly()
        val _ = process.waitFor(CleanupBudgetSeconds, TimeUnit.SECONDS)
    finally Files.delete(output)

  private def runtimeClasspath: String =
    val loaders = Iterator
      .iterate(Option(getClass.getClassLoader))(_.flatMap(loader => Option(loader.getParent)))
      .takeWhile(_.nonEmpty)
      .flatMap(_.iterator)
    val urls = loaders
      .collect { case loader: java.net.URLClassLoader => loader }
      .flatMap(_.getURLs)
      .map(url => Paths.get(url.toURI).toString)
    // java.class.path is the fallback for classloader setups with no URLClassLoader in the chain
    // (some build-tool test runners); there it carries the full test classpath instead.
    (urls ++ System.getProperty("java.class.path").split(File.pathSeparator)).toVector.distinct
      .mkString(File.pathSeparator)
